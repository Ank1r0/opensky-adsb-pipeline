# Task 05 — Large Scale Data Processing

## 1. Pipeline Overview

This task extends the Task 04 cleaning pipeline with a **Spark SQL analytics layer**. The pipeline reads the cleaned Parquet dataset produced in Task 04, registers it as a SQL view, and runs five meaningful Spark SQL queries that analyse the OpenSky ADS-B sensor network from different angles — coverage, signal quality, temporal behaviour, and sensor type comparison. All results are written to documented output paths and are designed to be reusable as inputs to later tasks (feature engineering, ML, visualisation).

| Property | Value |
|---|---|
| Processing engine | Apache Spark (PySpark) — local mode |
| Script | `scripts/data_processing/sql_pipeline.py` |
| Input | `data_examples/big_data_processing/cleaned.parquet` |
| Output | `data_examples/big_data_processing/analytics/` |
| SQL view registered | `sensor_data` |
| Queries executed | 5 |

---

## 2. Input Data

### 2.1 Source

The input is the cleaned Parquet file produced by the Task 04 pipeline (`scripts/data_processing/pipeline.py`). It is read directly from the local path `data_examples/big_data_processing/cleaned.parquet`.

| Property | Value |
|---|---|
| File | `data_examples/big_data_processing/cleaned.parquet` |
| Origin | Task 04 cleaning pipeline output |
| Raw source | OpenSky Network ADS-B snapshot — 9 January 2017, 16:00:00–16:00:04 UTC (4.56-second window) |
| Raw rows | 300,000 |
| Cleaned rows | ~196,000 (after Task 04 cleaning: decode errors, duplicates, multilateration dedup) |
| Columns | 23 (includes `aircraft_lat` and `aircraft_lon` decoded from ADS-B position messages using sensor coordinates as CPR reference) |

### 2.2 Why a sample is used

The full OpenSky dataset (`20170109_16_anonymized.avro`) is a large-scale file that exceeds the RAM and processing time available on a standard development machine. Time range validation on the sample confirmed that the 300,000 rows cover only the first **4.56 seconds** of the capture window (16:00:00–16:00:04 UTC on 9 January 2017) — it is a high-density snapshot of global ADS-B traffic at that instant rather than a recording spread across the full hour. This explains why temporal analysis by hour yields a single data point; meaningful time-series analysis requires processing the full file. All pipeline logic and SQL queries scale directly to the full dataset — only the input path needs to change.

---

## 3. Batch vs Streaming

**Batch processing** is the appropriate paradigm for this task because the input data is a historical, static snapshot — a 4.56-second ADS-B capture from January 2017. Batch processing answers aggregate questions over a fixed dataset: which sensors are the most active, what the signal quality distribution looks like across the network, and how message rates vary across sub-second time buckets. These are retrospective analytical questions that do not require results in real time.

**Streaming processing** would be appropriate for a different use case: tracking live aircraft positions, triggering alerts when a sensor goes offline, or detecting anomalous signal drops in near-real time. Since this project analyses a historical snapshot rather than a live data feed, batch processing with Spark SQL is the correct and efficient choice. The same Spark SQL queries could be applied to a micro-batch streaming pipeline (using Spark Structured Streaming) if the project were extended to ingest live ADS-B data from the OpenSky API.

---

## 4. Spark SQL Queries

The cleaned dataset is registered as a temporary SQL view named `sensor_data`:

```python
df_cleaned.createOrReplaceTempView("sensor_data")
```

Five queries are executed using `spark.sql(...)` against this view.

### Query 1 — Sensor Performance and Coverage Analysis

```sql
SELECT
    sensorType, sensorSerialNumber,
    COUNT(*)                     AS total_messages,
    ROUND(AVG(RSSIPacket), 2)    AS avg_signal_strength,
    MIN(RSSIPacket)              AS min_signal,
    MAX(RSSIPacket)              AS max_signal,
    ROUND(STDDEV(RSSIPacket), 2) AS signal_stddev
FROM sensor_data
GROUP BY sensorType, sensorSerialNumber
ORDER BY total_messages DESC
LIMIT 20
```

**Why this query is relevant:** Ground station coverage is the foundation of the OpenSky Network — the number of messages a sensor receives directly reflects how much airspace it monitors. This query identifies the top 20 sensors by message volume and characterises their signal quality (mean, min, max, standard deviation of RSSI). A high message count combined with low signal standard deviation indicates a stable, well-positioned sensor. These metrics are directly reusable in later tasks for sensor reliability scoring or as features for ML-based coverage prediction.

**Output:** `analytics/sensor_performance.parquet` + `analytics/sensor_performance_sample.csv`

---

### Query 2 — Sub-second Message Rate Analysis

```sql
SELECT
    CAST(FLOOR(timeAtServer - 1483977600) AS INT) AS second_offset,
    COUNT(*)                                       AS message_count,
    COUNT(DISTINCT sensorSerialNumber)             AS active_sensors,
    ROUND(AVG(RSSIPacket), 2)                      AS avg_signal
FROM sensor_data
GROUP BY CAST(FLOOR(timeAtServer - 1483977600) AS INT)
ORDER BY second_offset
```

**Why this query is relevant:** Time range validation on the sample revealed that all 300,000 rows fall within a **4.56-second window** (16:00:00–16:00:04 UTC). Grouping by hour would produce a single row with no analytical value. Instead, this query groups by whole-second offset from the start of the capture (`1483977600` = 2017-01-09 16:00:00 UTC), producing five rows (seconds 0–4) that show how message volume, active sensor count, and average signal strength vary across each second of the snapshot. This demonstrates that ADS-B traffic is bursty at sub-second resolution — a finding relevant to streaming window design in later tasks.

**Output:** `analytics/temporal_activity.parquet` + `analytics/temporal_activity_sample.csv`

---

### Query 3 — Signal Quality Distribution

```sql
SELECT
    CASE
        WHEN RSSIPacket >= 200 THEN 'Excellent (200+)'
        WHEN RSSIPacket >= 150 THEN 'Good (150-199)'
        WHEN RSSIPacket >= 100 THEN 'Fair (100-149)'
        WHEN RSSIPacket >= 50  THEN 'Poor (50-99)'
        ELSE 'Very Poor (<50)'
    END                                                AS signal_category,
    COUNT(*)                                           AS message_count,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER(), 2) AS percentage,
    ROUND(AVG(RSSIPacket), 2)                          AS avg_signal
FROM sensor_data
GROUP BY signal_category
ORDER BY avg_signal DESC
```

**Why this query is relevant:** Signal strength (RSSIPacket) is the primary quality indicator for ADS-B reception. Categorising messages into quality bands provides an immediate picture of how much of the network is operating at each level. The `SUM(COUNT(*)) OVER()` window function computes each category's share of total traffic without a subquery, demonstrating Spark SQL's support for analytical window expressions. This output is directly reusable for signal quality feature engineering and for setting thresholds in data quality validation pipelines.

**Output:** `analytics/signal_quality.parquet` + `analytics/signal_quality_sample.csv`

---

### Query 4 — Top and Bottom Performing Sensors (Window Functions)

```sql
WITH sensor_metrics AS (
    SELECT
        sensorSerialNumber, sensorType,
        COUNT(*)                  AS total_messages,
        ROUND(AVG(RSSIPacket), 2) AS avg_signal_strength
    FROM sensor_data
    GROUP BY sensorSerialNumber, sensorType
),
ranked_sensors AS (
    SELECT *,
        RANK() OVER (ORDER BY total_messages     DESC) AS message_rank,
        RANK() OVER (ORDER BY avg_signal_strength DESC) AS signal_rank
    FROM sensor_metrics
)
SELECT * FROM ranked_sensors
WHERE message_rank <= 10 OR signal_rank <= 10
ORDER BY message_rank
```

**Why this query is relevant:** Message volume and signal strength are two independent dimensions of sensor performance — a sensor may receive many messages at low signal strength (broad but noisy coverage) or fewer messages at very high signal strength (narrow but precise coverage). By ranking sensors independently on both dimensions using `RANK() OVER (...)`, this query identifies sensors that excel on either metric and those that balance both. The CTE structure (`WITH ... AS (...)`) keeps the logic readable and is a standard pattern in production SQL pipelines. The ranked output is reusable as a sensor quality index for downstream analytics.

**Output:** `analytics/sensor_rankings.parquet` + `analytics/sensor_rankings_sample.csv`

---

### Query 5 — Sensor Type Distribution and Comparison

```sql
SELECT
    sensorType,
    COUNT(DISTINCT sensorSerialNumber)               AS unique_sensors,
    COUNT(*)                                         AS total_messages,
    ROUND(AVG(RSSIPacket), 2)                        AS avg_signal_strength,
    ROUND(MIN(RSSIPacket), 2)                        AS min_signal,
    ROUND(MAX(RSSIPacket), 2)                        AS max_signal,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER(), 2) AS pct_of_total_messages
FROM sensor_data
GROUP BY sensorType
ORDER BY total_messages DESC
```

**Why this query is relevant:** The OpenSky Network operates two main receiver types — `mlat` (multilateration) and `adsb_icao` (direct ADS-B decoding). These types differ in how they determine aircraft position and what message formats they accept. Comparing them by unique sensor count, total message volume, and signal strength distribution reveals which receiver architecture contributes most to network coverage and where signal quality differences emerge. The `pct_of_total_messages` window aggregate shows each type's share of network traffic, which is a key input for network composition analysis in later tasks.

**Output:** `analytics/sensor_type_comparison.parquet` + `analytics/sensor_type_comparison_sample.csv`

---

## 5. Output

### 5.1 Output files

All results are written to `data_examples/big_data_processing/analytics/`. Each query produces a full Parquet file (reusable in later tasks) and a 50-row CSV sample (for inspection without tooling).

| File | Rows | Description |
|---|---|---|
| `sensor_performance.parquet` | 20 | Top 20 sensors by message count with signal stats |
| `sensor_performance_sample.csv` | 20 | Same — full result fits in CSV |
| `temporal_activity.parquet` | 5 | Message count and active sensors per second offset (0–4 s) |
| `temporal_activity_sample.csv` | 5 | Same |
| `signal_quality.parquet` | 5 | Signal quality band distribution |
| `signal_quality_sample.csv` | 5 | Same |
| `sensor_rankings.parquet` | Variable | Sensors ranked by volume and signal strength |
| `sensor_rankings_sample.csv` | 50 | First 50 ranked sensors |
| `sensor_type_comparison.parquet` | Variable | Per-type aggregation |
| `sensor_type_comparison_sample.csv` | Variable | Same — small result |

### 5.2 Reusability in later tasks

- `sensor_performance.parquet` and `sensor_rankings.parquet` → sensor reliability features for ML
- `signal_quality.parquet` → signal quality thresholds for feature engineering
- `temporal_activity.parquet` → time-series features for traffic prediction
- `sensor_type_comparison.parquet` → network composition baseline for streaming comparisons
- `cleaned.parquet` → primary input for Task 06 feature engineering; now includes `aircraft_lat` and `aircraft_lon` for spatial feature derivation (hotspot analysis, sensor-to-aircraft distance, flight path reconstruction)

---

## 6. How to Run

### 6.1 Prerequisites

| Requirement | Version |
|---|---|
| Python | 3.10 or later |
| Java | 11 or 17 (`JAVA_HOME` must be set) |
| Dependencies | `pip install -r requirements.txt` |

Key packages: `pyspark`, `pandas`, `pyarrow`.

**Important:** The Task 04 pipeline must be run first to produce `data_examples/big_data_processing/cleaned.parquet`. If the file is already present (it is committed to the repository), this step can be skipped.

### 6.2 Run the SQL pipeline

```bash
# From the project root (s22734/)
python scripts/data_processing/sql_pipeline.py
```

The script will:
1. Load `data_examples/big_data_processing/cleaned.parquet` into a Spark DataFrame
2. Register it as the SQL view `sensor_data`
3. Execute all 5 queries using `spark.sql(...)`
4. Print results to the console via `show()`
5. Write Parquet and CSV outputs to `data_examples/big_data_processing/analytics/`

### 6.3 Run via the pipeline orchestrator

```bash
python main.py
```

`main.py` runs all tasks in order. Task 05 will be invoked as part of the sequence.

---

## 7. Assumptions and Limitations

1. **Sample only.** The 300,000-row sample covers a 4.56-second snapshot of global ADS-B traffic (16:00:00–16:00:04 UTC, 9 January 2017). Aggregate metrics such as top sensor rankings and signal quality distributions are representative of this instant but should not be generalised to full-day or multi-day traffic without processing the full dataset. Temporal analysis at hourly or daily resolution requires the full file.
2. **Local Spark mode.** The pipeline runs in `local[*]` mode. Scaling to the full 21 GB dataset would require a cluster (e.g. Azure Databricks or HDInsight) and changing only the Spark session configuration and input path.
3. **Decoded columns are sparse.** As documented in Task 04, fields such as `Altitude_ft`, `Speed_kt`, and `Callsign` are 80–100 % null because only extended squitter messages (DF=17/18, ~8 % of the sample) carry flight performance data. The five queries in this task focus on sensor-level metrics (`RSSIPacket`, `sensorType`, `sensorSerialNumber`) which are populated for all records, ensuring meaningful aggregation results across the full cleaned dataset.
