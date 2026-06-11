# Task 13 — Final Project Demo (Slide Deck)

**Project:** Flight Trajectory Reconstruction & Sensor-Network Analytics
**Dataset:** OpenSky Network — Raw Mode S / ADS-B Messages
**Team:** s22734 (solo student, counted as a team of 2)

> This document is the presentation script. Each slide shows the on-slide content
> followed by *Speaker notes* (what to say out loud). The four mandatory sections —
> **pipeline architecture, ML results, visualization dashboard, business insights** —
> are labelled explicitly.

---

## Slide 1 — Title

**Flight Trajectory Reconstruction & Sensor-Network Analytics**
An End-to-End Big Data Pipeline on the OpenSky Network ADS-B Dataset

Team s22734 · Analysis of Large Data Sets (ADD)

*Speaker notes:*
> Good [morning/afternoon]. This is my end-to-end Big Data project built on the OpenSky Network ADS-B dataset. Over the semester it grew from raw radio messages into a full pipeline covering storage, distributed processing, machine learning, streaming, graph analytics, and a BI dashboard. I'll walk through the architecture, the ML results, the dashboard, and the business insights.

---

## Slide 2 — The Dataset

- **Source:** OpenSky Network — raw Mode S / ADS-B transponder messages
- **Format:** Apache Avro · **Licence:** ODbL 1.0
- **Capture:** 9 January 2017, 16:00 UTC — a ~4.56-second global snapshot
- **Working sample:** 300,000 raw records → **621,440 cleaned message rows** (95.1% decode success)
- **Scale:** 211 ground sensors · ~57,000 distinct aircraft
- Size verification: tabular, far above the 10,000-row minimum

*Speaker notes:*
> The data is raw radio: every row is one transponder message received by a ground sensor. A single hex payload decodes into position, velocity, and identity fields. My working sample is 300,000 raw records, which after decoding and cleaning becomes 621,440 message-level rows from 211 sensors and around 57,000 aircraft. It's a short, very dense snapshot of global air traffic.

---

## Slide 3 — A Dual-Entity Dataset (key framing)

The dataset describes **two linked subjects**:

| Aircraft (what flew) | Sensors (what observed them) |
|---|---|
| Position, velocity, altitude | Signal strength (RSSI), location, type |
| Trajectories, flight phases | Coverage, reliability, network structure |

- Aircraft-centric tasks: trajectory reconstruction, flight-phase classification
- Sensor-centric tasks: clustering, recommendation, graph centrality
- **The analytical centre of gravity shifted toward sensors** for the ML-heavy tasks, because the sensor metadata is dense, numeric, and complete — while aircraft fields are sparse and message-type-dependent

*Speaker notes:*
> This is the most important conceptual point. The dataset has two subjects — the aircraft, and the sensors that hear them. Early tasks focused on aircraft, reconstructing flight paths. But once I reached the machine-learning tasks, the sensor side was simply far more tractable: the signal and location metadata is dense and numeric, whereas aircraft fields like altitude or speed are sparse and only present for certain message types. So the centre of gravity of the analysis shifted toward the sensor network. That's why some results are about planes and some about sensors — it's the dataset's natural structure driving the methods.

---

## SECTION 1 — DATA PIPELINE ARCHITECTURE

## Slide 4 — Pipeline Architecture

```
OpenSky S3 / Azure Blob (Task 03)
        │
        ▼
[02] acquisition + validation + ADS-B decode (pyModeS)
        ▼
[03] trajectory reconstruction (CPR decoding)
        ▼
[04] PySpark cleaning ──► cleaned.parquet (621,440 rows)
        ├──► [05] Spark SQL analytics
        ├──► [06] feature engineering + PCA
        ├──► [07] K-Means clustering
        ├──► [08] SVD recommender
        ▼
[09/10] Kafka stream + Spark Structured Streaming (K-Means per batch)
        ▼
[11] Graph mining — PageRank, degree, communities
        ▼
[12] Metabase BI dashboard (SQLite backend)
```

- **One command runs everything:** `python main.py` (Tasks 02–12 in order)
- Each stage writes documented outputs to `data_examples/`
- Streaming and dashboard run via `docker compose` (Phase B)

*Speaker notes:*
> Here's the full pipeline. Raw data comes from cloud storage, gets decoded and cleaned with PySpark into a single Parquet file of 621,440 rows. That cleaned file feeds five downstream branches: SQL analytics, feature engineering, clustering, the recommender, and the streaming job. Graph mining and the dashboard sit at the end. The whole batch pipeline runs from one command — `main.py` — and I'll show that it actually runs end to end, twelve steps, all green.

---

## Slide 5 — Data Engineering (Tasks 02–06)

- **02 Acquisition & validation:** Avro read, pyModeS decode, validation report (95.1% decode rate)
- **03 Trajectory reconstruction:** CPR position decoding → **1,324 aircraft, 17,499 points**
- **04 Cleaning (PySpark):** dedup, multilateration handling → `cleaned.parquet`
- **05 Spark SQL analytics:** 5 queries — sensor performance, signal quality, temporal, type comparison
- **06 Feature engineering + PCA:** 25 features → **15 principal components** (84.7% variance)

*Speaker notes:*
> The engineering half: I acquire and validate the Avro data, decode every raw message, and reconstruct over 1,300 flight trajectories using CPR position decoding. The PySpark cleaning pipeline handles duplicates and multilateration. Then Spark SQL produces five analytical views of the sensor network, and feature engineering reduces 25 features to 15 principal components retaining about 85% of the variance — the input to clustering.

---

## SECTION 2 — MACHINE LEARNING RESULTS

## Slide 6 — ML Results: Clustering (Task 07)

- **Algorithm:** K-Means on 15 PCA components
- **k = 3** chosen by the **elbow method**
- **Evaluation:** Silhouette Score **0.21**, Davies-Bouldin **1.88**
- **Cluster distribution:** 57.6% / 34.4% / 8.0%
- Clusters act as **data-driven flight-phase / message-type profiles**
- Artefacts: `elbow_curve.png`, `cluster_scatter.png`, `cluster_profile.csv`

*Speaker notes:*
> For clustering I ran K-Means on the PCA features. The elbow method pointed to three clusters. The Silhouette score is 0.21 — modest, which is honest for real-world radio data with this much overlap, but the clusters are interpretable: they separate by message type, altitude band, and vertical rate, effectively giving data-driven flight-phase profiles. The split is roughly 58 / 34 / 8 percent. The elbow curve and scatter plot are both in the repository.

---

## Slide 7 — ML Results: Recommender + Streaming ML (Tasks 08, 10)

**Task 08 — SVD region→sensor recommender**
- Region (1°×1° grid) × sensor interaction matrix; SVD with 10 latent factors
- **Precision@5 = 0.175** — on average 17.5% of the top-5 recommended sensors per region actually covered that region (held-out test)

**Task 10 — Streaming ML**
- Pre-trained K-Means (k=3) applied to each Kafka micro-batch
- 5,000 messages, 5 micro-batches, 30-second tumbling windows

*Speaker notes:*
> Two more ML pieces. The recommender treats geographic regions as "users" and sensors as "items", builds an interaction matrix, and uses SVD to recommend which sensors best cover a region. Precision-at-5 is 0.175 — meaning about one in six recommended sensors is a genuine hit, reasonable given the extreme sparsity. In streaming, I reuse a pre-trained K-Means model and apply it live to each Kafka micro-batch, aggregating into 30-second windows. So the same ML travels from batch into the real-time path.

---

## SECTION 3 — VISUALIZATION DASHBOARD

## Slide 8 — Dashboard Overview (Task 12 — Metabase)

- **Tool:** Metabase (Docker), reading a **SQLite** backend built from all task outputs
- **6 panels covering all 5 result aspects:**
  1. Signal Quality Distribution (donut) — *data overview*
  2. Signal vs Volume per Sensor Type (grouped bar) — *Task 05 analytics*
  3. K-Means Cluster Centroids (table) — *ML results*
  4. Messages per Streaming Window (bar) — *Task 10 streaming*
  5. Top-20 Aircraft by PageRank (bar) — *Task 11 graph*
  6. Sensor Type Comparison (combo bar+line) — *business KPI*

*(Show `data_examples/dashboard/screenshots/dashboard_overview.png`)*

*Speaker notes:*
> The dashboard is built in Metabase, running in Docker against a SQLite database I generate from every task's output. There are six panels and together they cover all five required aspects. Let me walk through each one.

---

## Slide 9 — Dashboard: Chart Walkthrough

| Chart | What it communicates |
|---|---|
| 1. Signal quality donut | 75% of all messages are weak signal (Very Poor + Poor) |
| 2. Signal vs volume per type | dump1090 = loud but fewer; OpenSky = volume backbone |
| 3. Cluster centroids | the 3 flight-phase profiles in original feature units |
| 4. Messages per window | live traffic volume across 30-second windows |
| 5. Top-20 PageRank | the most network-visible aircraft (top heard by 38 sensors) |
| 6. Sensor type comparison | dump1090 103,790 msgs; SBS-3 an outlier on both axes |

*Speaker notes:*
> Chart one shows three-quarters of messages are weak signal — a coverage finding. Chart two compares signal quality against volume per receiver type. Chart three is the cluster profiles in real units. Chart four is the live streaming volume per window. Chart five ranks the most-heard aircraft from the graph analysis. And chart six is the executive summary: which receiver hardware carries the network. Every chart except the centroid table is interactive through Metabase's drill-down.

---

## Slide 10 — Streaming & Graph Insights (Tasks 09–11)

- **Task 09 anomaly detection:** steep-descent flag (VertRate < −2000 fpm) on the stream
- **Task 11 graph:** sensor→aircraft bipartite graph, **54,731 nodes / 62,747 edges**
  - **PageRank:** top aircraft received by **38 sensors**
  - **Degree:** top sensor receives **6,390** distinct aircraft (~21× average)
  - **Communities:** 51 sensor clusters; one dominant core of **128 / 211 sensors**

*Speaker notes:*
> The streaming consumer also flags anomalies — aircraft in steep descent. The graph analysis models the sensor-to-aircraft reception network: nearly 55,000 nodes. PageRank finds the most widely-heard aircraft, degree analysis exposes the load concentration, and community detection finds that 128 of the 211 sensors form a single dominant European core, with 31 isolated outliers. These feed directly into the business insights.

---

## SECTION 4 — BUSINESS INSIGHTS

## Slide 11 — Business Insights (concrete & actionable)

1. **Load is dangerously concentrated.** Top sensor hears 6,390 aircraft (~21× average); 75% of messages are weak-signal.
   → *Prioritise uptime monitoring & redundancy for the top-10 sensors — their failure would disproportionately cut coverage.*

2. **The smallest cluster flags anomalies.** Cluster 2 (8% of traffic) shows the lowest streaming RSSI (19 dBm vs 72 dBm centroid).
   → *Route Cluster 2 events to an alerting channel — edge-of-range receivers or unusual behaviour.*

3. **One dominant core + isolated outliers.** 128/211 sensors form one community; 31 are isolated.
   → *Review the 31 isolated sensors: decommission low-value ones, promote genuine boundary-coverage assets.*

*Speaker notes:*
> Three concrete, actionable insights. One: network load is concentrated in a handful of sensors — those are the ones to protect with monitoring and redundancy. Two: the smallest cluster lines up with the weakest live signal, so it's the natural trigger for an anomaly alert. Three: the network is one big core plus 31 isolated sensors — those outliers are candidates either for decommissioning or for being promoted as valuable edge-coverage assets. Each insight ties to a specific number from the project.

---

## Slide 12 — Cloud Journey & FinOps Lesson

- **Used:** Azure **Blob Storage** for the raw dataset — *still live today*, so the project's storage layer is genuinely still running in the cloud
- **Region constraint:** the Polish region didn't support student-subscription for the needed services → deployed in **Sweden Central**
- **Cost reality:** compute experiments cost **~€2/day idle**, **€8 in one active day (~8% of the budget)**; total Azure spend **€30.92**
- **GCP credits** arrived later, but migrating finished Azure work would cost more *time* than it saved *money*
- **Decision:** keep Blob Storage on Azure, move all **compute local** (Docker + PySpark) from Task 09 — architecture stayed cloud-portable

*Speaker notes:*
> On infrastructure — and I'll be candid here. I used Azure Blob Storage for the raw data, and it's still running today. I had to deploy in Sweden because the Polish region didn't support my student subscription for the services I needed. The cost lesson was sharp: idle servers cost two euros a day, and one active day burned eight euros — eight percent of my whole budget in a day. I later received GCP credits, but migrating finished work would have cost more time than money. So I kept storage in the cloud and moved compute local. Honestly: as a FinOps practitioner I failed — the budget evaporated faster than I could plan. As a Data Engineer, I never stopped shipping. The code stayed cloud-portable the whole way.

---

## Slide 13 — Honest Reflection & What This Delivers

**Delivered**
- Reproducible 12-step pipeline (`python main.py`), all reports (01–12), working dashboard
- 3 of 5 original research questions answered

**Open (honestly)**
- Interactive air-traffic map and an explicit flight-phase classifier — not completed (time + the sensor-ward analytical shift)

**What this project is**
- A **clean, simple, reproducible analytics foundation** — deliberately not over-engineered — that others can extend toward the aircraft-centric questions

*Speaker notes:*
> Being honest about scope: I delivered a reproducible twelve-step pipeline, all the documentation, and a working dashboard, and I answered three of my five original questions. The interactive map and a dedicated flight-phase classifier didn't get finished — partly time, partly the shift toward the sensor side. What I'm proud of is that the result is a clean, simple, reproducible foundation. It's not over-engineered, it runs from one command, and someone could pick it up and push it toward the aircraft questions I left open.

---

## Slide 14 — Conclusion

- End-to-end Big Data pipeline: acquisition → storage → processing → ML → streaming → graph → BI
- Runs from a single command; fully documented (Tasks 01–12)
- Honest engineering: cloud-portable design, local execution, reproducible results

**Thank you — questions?**

*Speaker notes:*
> To wrap up: this is a complete, honest, end-to-end Big Data project — from raw radio messages to a business dashboard, runnable from one command and documented at every stage. Thank you. I'm happy to take questions.

---

## Appendix — Live demo checklist (for the session)

1. `python main.py` — show the 12-step summary table (all green)
2. `docker compose up -d metabase` → open `http://localhost:3000` → show the live dashboard
3. Open `data_examples/graph_mining/graph_visualisation.png` — the sensor community graph
4. Open `documentation/` — show all 12 task reports present
5. Have `dashboard_overview.png` ready as a fallback if the live dashboard misbehaves
