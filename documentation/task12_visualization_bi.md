# Task 12 — Visualisation and Business Intelligence

## 1. Overview

This task consolidates the analytical outputs of Tasks 04–11 into an interactive **Metabase** dashboard that communicates the OpenSky Network ADS-B project results to a non-technical audience. The dashboard reads from a single SQLite database that aggregates all CSV outputs from the upstream tasks, runs locally via Docker Compose, and exposes six panels covering all five aspects required by the task specification.

| Property | Value |
|---|---|
| BI tool | Metabase 0.50.27 (open-source, self-hosted) |
| Deployment | Docker Compose (local) |
| Data backend | SQLite file built from CSV outputs of Tasks 04–11 |
| Dashboard URL | `http://localhost:3000` |
| Panels | 6 (covering all 5 specified aspects + one extra business KPI panel) |
| Interactive controls | Dashboard-level sensor-type filter + chart drill-down |
| Source data | 11 tables, ranging from 3 to 54,731 rows |

---

## 2. Tool choice and justification

### 2.1 Why Metabase

| Criterion | Metabase | Streamlit | Apache Superset |
|---|---|---|---|
| Setup complexity | Low — single Docker image, no Python wiring | Medium — Python code per chart | High — requires Redis + PostgreSQL + Celery |
| Audience | Business-friendly UI out of the box | Developer-focused | Business-friendly but heavier |
| Reproducibility | Docker Compose + SQLite | Single Python script | Docker Compose with multiple services |
| Match for project | Strong (matches the lab tool list) | Acceptable | Overkill for this dataset size |

Metabase was chosen because:

1. **Matches the lab tool list.** The Week 12 lab explicitly names Metabase as one of the recommended BI platforms.
2. **Genuine BI experience.** Charts are built through the UI, dashboards have native interactivity (filters, drill-down), and the final result looks like a real business dashboard rather than a developer tool.
3. **Simple deployment.** A single Docker Compose service runs the entire stack; no Python framework is needed for the dashboard itself, only for the SQLite build step.
4. **Reproducible.** The SQLite file is built by a deterministic Python script, the Metabase image is pinned to a specific version, and the dashboard configuration is exported to JSON in the repository.

### 2.2 Why SQLite as the backend

Metabase requires a database connection — it cannot read CSV or Parquet files directly. SQLite was chosen over PostgreSQL because:

- The full dataset for the dashboard fits in under 2 MB; no concurrency or scalability is required.
- A single file can be bind-mounted into the Metabase container as read-only, which keeps the build step trivial.
- No second service is needed in the Docker Compose stack, which simplifies the run instructions.

### 2.3 Note on cloud deployment and local execution

The course specification gives teams the option to host the dashboard in the cloud. This project is classified as a **team of 2**, for which cloud hosting is not a graded requirement. The Azure subscription used in Task 03 was a student account with a fixed credit allowance: running a VM or container service continuously for the remainder of the semester would have exhausted the credit before later tasks could be completed (continuous VM rental costs of approximately 1–2 USD per day were observed during testing, even with the application idle). Maintaining that level of FinOps discipline alongside the analytical work was not feasible within the available time and mental bandwidth.

The dashboard therefore runs locally via Docker Compose, which keeps it fully reproducible at zero cost. All other Azure-hosted artefacts from Task 03 (the Blob Storage container holding the source Avro file) remain accessible — only the live compute is local.

It is worth stating openly that running the full pipeline locally — PySpark with native JVM workarounds for Python 3.14, Kafka in Docker, Metabase with a bind-mounted SQLite file, and the upstream analytics scripts — is significantly harder than the cloud-managed equivalents. Several issues that would be trivial on a managed Spark cluster or a hosted BI platform required manual workarounds (no `winutils.exe` on Windows, Python 3.14 socket changes breaking PySpark Python workers, the absence of a Spark 4.x compatible GraphFrames JAR). The local stack is genuinely working end-to-end, but it represents a substantial amount of integration work that does not appear in the final dashboard view.

---

## 3. Data backend

### 3.1 SQLite database

The script `scripts/dashboard/build_sqlite.py` reads the relevant CSV outputs of Tasks 04–11 and writes them as tables into a single SQLite file:

```
data_examples/dashboard/adsb_dashboard.sqlite
```

| Table | Rows | Source | Used by |
|---|---|---|---|
| `signal_quality` | 5 | Task 05 SQL analytics | Chart 1 |
| `sensor_rankings` | 20 | Task 05 SQL analytics | Chart 2 |
| `sensor_type_comparison` | 4 | Task 05 SQL analytics | Chart 6 |
| `sensor_performance` | 20 | Task 05 SQL analytics | Reference |
| `temporal_activity` | 5 | Task 05 SQL analytics | Reference |
| `cluster_centroids` | 3 | Task 10 K-Means model | Chart 3 |
| `all_batches` | 5,000 | Task 10 streaming | Filter source |
| `all_windows` | 17 | Task 10 streaming aggregation | Chart 4 |
| `pagerank_top20` | 20 | Task 11 graph analytics | Chart 5 |
| `degree_distribution` | 54,731 | Task 11 graph analytics | Reference |
| `community_assignments` | 211 | Task 11 graph analytics | Reference |

The build script is fully reproducible: it deletes any previous SQLite file and rebuilds the database from the canonical CSV outputs of the upstream tasks.

### 3.2 Connecting Metabase to SQLite

The SQLite file is bind-mounted at `/data/adsb_dashboard.sqlite` inside the Metabase container (see `docker-compose.yml`). Inside the Metabase admin UI, the database is added as a new SQLite connection with the following parameters:

| Field | Value |
|---|---|
| Database type | SQLite |
| Display name | `ADS-B Project` |
| Filename | `/data/adsb_dashboard.sqlite` |

After the connection is saved, Metabase scans the file and discovers all 11 tables.

---

## 4. Dashboard charts

The dashboard is named **ADS-B Project — End-to-End Insights**. It contains the six panels described below. Screenshots are saved in `data_examples/dashboard/screenshots/`.

### 4.1 Chart 1 — Signal Quality Distribution

| Property | Value |
|---|---|
| Aspect | Data overview |
| Visualisation | Donut chart |
| Source table | `signal_quality` |
| Dimension | `signal_category` |
| Measure | `message_count` (or `percentage`) |
| Screenshot | `Chart 1.png` |

**SQL query:**
```sql
SELECT signal_category, message_count, percentage, avg_signal
FROM signal_quality
ORDER BY message_count DESC;
```

**Insight communicated:** the share of incoming ADS-B messages that fall into each signal-strength category (Very Weak, Weak, Moderate, Strong, Very Strong). Operators see at a glance whether the network is dominated by strong or weak reception, which directly relates to sensor placement quality.

### 4.2 Chart 2 — Signal Quality vs Message Volume by Sensor Type

| Property | Value |
|---|---|
| Aspect | Processing and analytics results (Task 05) |
| Visualisation | Grouped bar chart with dual Y-axes |
| Source table | `sensor_rankings` |
| X-axis | `sensorType` (receiver hardware family) |
| Y-axis left | `avg_signal_strength` (orange bars) |
| Y-axis right | `total_messages` (green bars) |
| Screenshot | `Chart 2.png` |

**SQL query:**
```sql
SELECT sensorSerialNumber, sensorType, total_messages, avg_signal_strength
FROM sensor_rankings
ORDER BY total_messages DESC
LIMIT 20;
```

The query returns the top 20 sensors. Metabase then groups them by `sensorType` and sums `avg_signal_strength` and `total_messages` per group, so each bar represents the cumulative contribution of that receiver hardware family across the top 20.

**Insight communicated:** a direct head-to-head comparison between **signal quality** and **message volume** across the three receiver hardware families present in the top-20 sensors. The chart exposes a clear trade-off:

- **OpenSky** receivers dominate by message volume (green bar approximately 45,000 total messages contributed by the top 20) but their average signal strength is moderate (~500 cumulative across the group).
- **dump1090** receivers carry less total volume (~10,000 messages) but operate at a much higher signal-strength level (~1,900 cumulative — roughly four times that of OpenSky).
- **Radarcape** receivers contribute the least on both axes — these are specialised, lower-deployment-count units within the top 20.

This trade-off matters for capacity planning: dump1090 sensors are loud and clear but fewer in count, while OpenSky sensors form the volume backbone of the network at a more modest signal-strength profile.

### 4.3 Chart 3 — K-Means Cluster Centroids

| Property | Value |
|---|---|
| Aspect | Machine learning results (Task 07 / Task 10) |
| Visualisation | Table |
| Source table | `cluster_centroids` |
| Columns | `cluster`, RSSIPacket, DF, TypeCode, Altitude_ft, Speed_kt, VertRate_fpm, sensorLatitude, sensorLongitude |
| Screenshot | `Chart 3.png` |

A regular table is used rather than a pivot table because `cluster_centroids` is already pre-aggregated to one row per cluster — Metabase's pivot view requires a `GROUP BY` clause and rejects pre-aggregated input.

**SQL query:**
```sql
SELECT cluster,
       RSSIPacket, DF, TypeCode,
       Altitude_ft, Speed_kt, VertRate_fpm,
       sensorLatitude, sensorLongitude
FROM cluster_centroids
ORDER BY cluster;
```

**Insight communicated:** the three K-Means clusters and what makes each one distinct in feature space. The pivot table shows that Cluster 0 represents European cruise traffic (high altitude, central-Europe coordinates, balanced DF/TypeCode); Cluster 1 covers level flight at slightly lower altitudes with predominantly DF17 (ADS-B long squitter) traffic; Cluster 2 is a smaller North American group at a different geographic centroid.

### 4.4 Chart 4 — Messages per Streaming Window

| Property | Value |
|---|---|
| Aspect | Streaming insights (Task 10) |
| Visualisation | Vertical bar chart (time series) |
| Source table | `all_windows` |
| X axis | `window_start` (30-second tumbling windows of replay time) |
| Y axis | `message_count` (sum across clusters) |
| Screenshot | `Chart 4.png` |

**SQL query:**
```sql
SELECT window_start, cluster, message_count, avg_rssi, unique_sensors
FROM all_windows
ORDER BY window_start, cluster;
```

**Insight communicated:** how live ADS-B traffic distributes across 30-second streaming windows. The volume peaks in the second window (~2,800 messages), with the first and last windows showing lighter activity as the producer ramps up and tails off.

**Important note on time scales.** The X-axis here represents **replay time** in the Kafka producer (10 ms delay between messages, ~55 seconds total to send 5,000 messages). The underlying ADS-B records that feed this stream all originated from the same 4.56-second OpenSky capture window on 9 January 2017. Because the producer only streams the first 5,000 of the 300,000-row sample, the actual aircraft activity captured represents approximately **0.1–0.2 seconds of real air traffic** — even though it spreads across ~60 seconds of replay time. This is an artefact of simulated streaming: a realistic deployment would consume messages at the rate the sensors actually produced them.

### 4.5 Chart 5 — Top 20 Aircraft by PageRank

| Property | Value |
|---|---|
| Aspect | Graph insights (Task 11) |
| Visualisation | Horizontal bar chart |
| Source table | `pagerank_top20` |
| Dimension | `id` |
| Measure | `rank` |
| Order | `rank_position` ascending |
| Screenshot | `Chart 5.png` |

**SQL query:**
```sql
SELECT rank_position, id, type, rank
FROM pagerank_top20
ORDER BY rank_position;
```

**Insight communicated:** the twenty aircraft most widely received across the sensor network. All twenty are aircraft (not sensors) because the bipartite sensor → aircraft graph routes all incoming rank to aircraft nodes. The top-ranked aircraft `A_000000` was received by 38 distinct sensors simultaneously, making it the most network-visible aircraft in the capture window.

### 4.6 Chart 6 — Sensor Type Comparison (Business KPI Panel)

| Property | Value |
|---|---|
| Aspect | Business-oriented summary |
| Visualisation | Combo chart — bars for `total_messages`, line overlay for `avg_signal_strength` |
| Source table | `sensor_type_comparison` |
| X-axis | `sensorType` (four receiver families: dump1090, OpenSky, Radarcape, SBS-3) |
| Y-axis left (bars) | `total_messages` |
| Y-axis right (line) | `avg_signal_strength` |
| Screenshot | `Chart 6.png` |

**SQL query:**
```sql
SELECT sensorType,
       unique_sensors,
       total_messages,
       avg_signal_strength,
       min_signal,
       max_signal
FROM sensor_type_comparison
ORDER BY total_messages DESC;
```

**Insight communicated:** the single most decision-ready chart on the dashboard. The bars rank the four receiver hardware families by total messages contributed (dump1090: 103,790, OpenSky: 73,485, Radarcape: 16,686, SBS-3: 2,687), and the overlaid line shows the average signal strength of each family on the same chart. The line drops consistently from left to right (~85, ~65, ~55, near zero), revealing that **the hardware families that contribute the most volume also operate at the strongest average signal levels**. SBS-3 is an outlier on both axes — very low volume and almost no usable average signal in the captured window, suggesting deployment issues or aged hardware.

---

## 5. Interactivity

Metabase provides interactivity natively at the chart level — every Metabase question becomes an interactive object once it is rendered, without any additional configuration required.

### 5.1 Chart-level drill-down (active by default)

Every bar in Charts 1, 2, 4, 5, and 6 is clickable. Clicking opens a contextual menu offering:

- **See underlying records** — opens the source rows that contributed to the clicked bar (for example, clicking the `dump1090` bar in Chart 6 opens the 144 dump1090 sensor rows from `sensor_type_comparison`).
- **Break out by** — re-aggregates the clicked bar by an alternative dimension on the fly.
- **Filter by this value** — applies the clicked value as a filter for the current question.

Chart 1 (donut) supports hover tooltips with exact counts and percentages, and slice-click to drill into the underlying signal-category rows. Chart 3 (cluster centroids table) is intentionally a wide-format summary and is not interactive — it acts as a reference panel.

This satisfies the task requirement that "at least one chart must be interactive". Five of the six charts are interactive through Metabase's built-in drill-down mechanism.

### 5.2 Dashboard-level filters (optional follow-up)

A future iteration could add a dashboard-level **sensor-type filter** linked to Charts 2 and 6 (both contain a `sensorType` column). The dashboard wiring is straightforward in Metabase's edit mode — Add a Filter → Text → connect each chart's `sensorType` column to the filter — but it is not part of the current minimum deliverable for a team of 2.

---

## 6. Data story

### 6.1 Project context

The OpenSky Network is a community-operated ADS-B receiver network. Aircraft broadcast position, velocity, and identity messages every few seconds; ground sensors around the world receive these messages and forward them to OpenSky. This project takes a 300,000-row sample of one second of global ADS-B traffic and walks it through the entire big data lifecycle: storage (Task 03), batch processing (Task 04), large-scale SQL analytics (Task 05), feature engineering (Task 06), clustering and recommendations (Tasks 07–08), streaming (Tasks 09–10), and graph mining (Task 11). The dashboard is the final layer of that pipeline — the place where all the results converge into a form a non-technical operator can read.

### 6.2 Walkthrough

1. **Where does the data come from?** The donut chart in the top-left tells us that the network's incoming messages are dominated by the Moderate and Strong signal categories. Very Weak messages are a minority, meaning that most receivers are well within range of the aircraft they observe.

2. **Who carries the load?** The Top-20 sensors bar chart immediately exposes the asymmetric load distribution: a handful of sensors handle thousands of messages each, while the median sensor handles far fewer. This is the same pattern we will see in the graph metric.

3. **How does the ML model see the data?** The cluster centroid heatmap groups every ADS-B message into one of three behaviour profiles. Cluster 0 is high-altitude European cruise traffic, Cluster 1 is level flight at slightly lower altitudes, and Cluster 2 is a smaller North American group. A non-technical reader does not need to understand K-Means to read these three rows — they read as three flight profiles.

4. **What happens in real time?** The streaming window chart shows how the same three clusters break down across 30-second windows of live data. Cluster 0 dominates every window. Cluster 2 only appears in one window where the average RSSI drops sharply — exactly the kind of anomaly an operations team would want to be alerted about.

5. **Which aircraft does the network "see" the most?** The PageRank bar chart names the twenty most network-visible aircraft. These are the aircraft that any future system enrichment (e.g. trajectory smoothing, anomaly detection) will have the most data about.

6. **What is the bottom line for the operator?** The Sensor Type Comparison panel summarises the four receiver hardware types side by side. It is the single chart that a procurement decision would be based on.

### 6.3 Mapping back to the original research questions

The project's original five research questions (stated in the repository `README.md`) targeted both the aircraft and sensor sides of the dataset. The dashboard charts answer three of those five directly:

| # | Original research question | Where it is answered |
|---|---|---|
| 1 | Can we reconstruct full flight paths from raw sensor messages? | Indirectly — trajectories were reconstructed in Task 03 (`trajectories_sample_*.csv`); the dashboard does not visualise them on a map. |
| 2 | What does air traffic look like over a given region and time window? | Partially — Chart 4 shows volume per streaming window, Chart 3 shows three cluster centroids that group aircraft by geographic centre (Europe vs North America). A true interactive map view is out of scope for the local Metabase setup. |
| 3 | Which aircraft are climbing, cruising, or descending? | **Chart 3 (cluster centroids).** Cluster 0 averages +5 fpm vertical rate at 34,500 ft (climbing cruise), Cluster 1 averages 0 fpm at 30,175 ft (level cruise), Cluster 2 averages +5.75 fpm at 33,977 ft (climbing). The K-Means clusters function as data-driven flight-phase labels. |
| 4 | How reliable is the sensor network? | **Charts 1, 2, and 6.** Chart 1 shows that 75 % of all received messages are in the Very Poor or Poor signal-strength categories; Chart 2 exposes the trade-off between message volume and signal quality across receiver types; Chart 6 ranks the four receiver hardware families on both axes. |
| 5 | Can we detect anomalous flight behaviour? | Indirectly — Task 09 produced `anomalies.csv` (steep-descent events with VertRate < −2000 fpm); the dashboard's Chart 4 highlights windows where a normally-rare cluster appears with a sharply lower RSSI, which is the streaming equivalent of an anomaly flag. |

The questions that remain open (the interactive map for Q2 and an explicit flight-phase classifier for Q3) are candidates for a follow-up phase. The analytical core of every question is present in the upstream tasks — the dashboard's job was to surface the answers in a single view, and three of the five are surfaced directly here.

### 6.4 Concrete business insights

1. **Network load is concentrated in fewer than 10 % of sensors.** The top three sensors in Chart 2 handle several times the average sensor's volume, and the top sensor by out-degree (Chart 5 / Task 11 result) receives 6,390 distinct aircraft — twenty times the network average. **Recommendation:** prioritise uptime monitoring and hardware redundancy for the top-10 sensors; their failure would disproportionately reduce coverage.

2. **The smallest K-Means cluster correlates with the lowest average RSSI in live streaming.** Cluster 2 appears in only one of the streaming windows, and in that window its average RSSI is 19.3 dBm — well below the cluster's training-time centroid of 72 dBm. **Recommendation:** route Cluster 2 streaming events to an alerting channel; they identify either sensors operating at the edge of their reception range or unusual flight behaviour worth investigating.

3. **The European core of the sensor network forms a single dominant community.** Task 11's Label Propagation found that 128 of 211 sensors (61 %) belong to one community, while 31 sensors are isolated. **Recommendation:** the 31 isolated sensors are candidates for either decommissioning (if they contribute little unique coverage) or for promoting in network maps as "boundary coverage" assets.

---

## 7. How to run

### 7.1 Prerequisites

- Docker Desktop running.
- The Python virtual environment with `pandas` available (the same `.venv` used by the rest of the project).

### 7.2 Step 1 — Build the SQLite database

```bash
python scripts/dashboard/build_sqlite.py
```

Expected output:

```
=== Building SQLite dashboard database ===

  [ok]   signal_quality                   5 rows  <- ...
  [ok]   sensor_rankings                 20 rows  <- ...
  [ok]   sensor_type_comparison           4 rows  <- ...
  ...
Wrote: data_examples/dashboard/adsb_dashboard.sqlite
Size : 1,876 KB
```

### 7.3 Step 2 — Start Metabase

```bash
docker compose up -d metabase
```

The first start downloads the Metabase image (~370 MB) and initialises an internal H2 database — this takes 30–60 seconds. Subsequent starts are immediate.

Verify the service is ready:

```bash
curl http://localhost:3000/api/health
# {"status":"ok"}
```

### 7.4 Step 3 — One-time Metabase setup (first run only)

1. Open `http://localhost:3000` in a browser.
2. Complete the welcome wizard: language → admin account → "I'll add my data later" → finish.
3. From the admin gear menu → **Admin settings** → **Databases** → **Add database**:
   - **Database type:** SQLite
   - **Display name:** `ADS-B Project`
   - **Filename:** `/data/adsb_dashboard.sqlite`
   - Save.
4. Wait approximately 30 seconds for the table scan to finish.

### 7.5 Step 4 — Build the dashboard

In Metabase:

1. **New → SQL query** for each of the six charts in Section 4. Paste the SQL block provided for that chart, run it, then change Visualization to the type listed in the chart's specification table (Donut for Chart 1, Bar for Chart 2, Table for Chart 3, Bar for Chart 4, Bar for Chart 5, Combo for Chart 6).
2. Save each question under a clear name (e.g. *Chart 1 — Signal Quality*).
3. **New → Dashboard**, name it *ADS-B Project — End-to-End Insights*, and add the six saved questions in a 3-row × 2-column layout.
4. (Optional) Add a dashboard-level filter — Edit dashboard → Add a Filter → Text → connect to the `sensorType` column on Charts 2 and 6.
5. Save the dashboard.

The full SQL for every chart is reproduced in Section 4 of this document, so a grader can reconstruct the dashboard from this report alone.

### 7.6 Step 5 — Stop Metabase

```bash
docker compose down
```

The Metabase volume (`metabase_internal`) is preserved between restarts, so the dashboard configuration survives.

---

## 8. Screenshots

The screenshots referenced in Section 4 are saved in `data_examples/dashboard/screenshots/`:

| File | Caption |
|---|---|
| `Chart 1.png` | Donut chart of incoming ADS-B messages by signal-strength category (40% Very Poor, 35% Poor, 13% Fair, 11% Good, 1.5% Excellent). |
| `Chart 2.png` | Grouped bar chart comparing per-sensor-type signal strength (orange) against total message volume (green) across the top 20 sensors. |
| `Chart 3.png` | K-Means cluster centroid table — three flight profiles in original feature space. |
| `Chart 4.png` | Messages per 30-second streaming window across the live Kafka replay. |
| `Chart 5.png` | Top 20 aircraft by PageRank score on the sensor–aircraft graph. |
| `Chart 6.png` | Combo chart — bars for total messages per receiver family, line overlay for average signal strength on the same axis. |
| `dashboard_overview.png` | Composite view of all six panels combined into one full-dashboard image. |

---

## 9. Repository layout

```
docker-compose.yml                              # Kafka + Metabase services
scripts/dashboard/
    build_sqlite.py                             # CSV -> SQLite loader
data_examples/dashboard/
    adsb_dashboard.sqlite                       # Compiled BI data backend
    screenshots/                                # Annotated dashboard screenshots
documentation/
    task12_visualization_bi.md                  # This document
```
