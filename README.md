# Flight Trajectory Reconstruction & Sensor-Network Analytics
### An End-to-End Big Data Pipeline on the OpenSky Network ADS-B Dataset
### Team: s22734

---

## 1. Project Overview

This project takes raw Mode S / ADS-B transponder messages collected by the **OpenSky Network** and runs them through a complete Big Data lifecycle: acquisition, cloud storage, distributed cleaning, SQL analytics, feature engineering, machine learning (clustering and recommendation), **simulated** streaming (the cleaned data is replayed through Kafka), graph mining, and an interactive BI dashboard.

The dataset is a 300,000-row sample of a short snapshot of global ADS-B traffic (9 January 2017, 16:00 UTC). After decoding and cleaning it yields **196,648 message-level rows** across **187 active ground sensors** and **~21,000 aircraft**. (A larger 1M-record sample was also used at times, producing ~600K cleaned rows; the committed, reproducible pipeline uses the 300K sample.)

The analysis evolved from an aircraft-centric framing (trajectory reconstruction) toward a **sensor-network reliability** focus, because the course tasks (Spark SQL, clustering, streaming windows, PageRank, BI) align most naturally with the dense numeric sensor metadata. See Section 6 for how the original research questions map to delivered results.

> ### ⚠️ Note on sample sizes (please read first)
> Different tasks in this project were run on **different sample sizes — roughly 200,000 to 600,000 cleaned rows** — depending on the task. This was a deliberate, practical choice: a full run on the larger sample takes ~40 minutes on the available hardware, which was not feasible to repeat for every iteration alongside coursework and other subjects.
>
> **The underlying dataset and pipeline are identical in every case** — only the number of input rows differs (the 300K-record sample cleans to ~196,648 rows; the 1M-record sample cleans to ~621,440 rows). As a result, some task reports (06, 07, 08, 10, 11) quote the larger ~621,440-row figures, while this README, the dashboard, and the final-demo materials quote the reproducible 300K-sample figures (~196,648 rows) that `python main.py` produces by default. The numbers scale proportionally; the methods, code, and conclusions do not change.

---

## 2. Quick Start

### Prerequisites
- Python 3.14, with the project virtual environment activated
- Docker Desktop (only for the streaming and dashboard services — Tasks 09/10/12)

### Install dependencies
```bash
pip install -r requirements.txt
```

### Run the full batch pipeline (Tasks 02–12)
```bash
python main.py
```
This single command runs every batch stage in dependency order: data acquisition → validation → trajectory reconstruction → PySpark cleaning → EDA → Spark SQL analytics → feature engineering → K-Means clustering → SVD recommender → stream-model training → graph mining → dashboard database build. Each step is timed, and a summary table is printed at the end.

```bash
python main.py --quick     # skip the heaviest Spark/clustering stages for a fast smoke test
```

### Run the service-based components (Tasks 09/10/12 — require Docker)
These cannot run inside the single batch process because they depend on a live Kafka broker and a Metabase server. `main.py` prints these instructions at the end under **Phase B**:

```bash
# Tasks 09/10 — Kafka stream processing & Spark streaming analytics
docker compose up -d kafka
python scripts/streaming/spark_streaming.py   # start the consumer first
python scripts/streaming/producer.py          # then the producer (second terminal)

# Task 12 — Metabase BI dashboard
python scripts/dashboard/build_sqlite.py
docker compose up -d metabase
# open http://localhost:3000 and connect SQLite at /data/adsb_dashboard.sqlite
```

---

## 3. Pipeline Architecture

```
                 OpenSky S3  /  Azure Blob (Task 03)
                              │
                              ▼
   [Task 02] acquisition + validation + ADS-B decode (pyModeS)
                              │
                              ▼
   [Task 03] trajectory reconstruction (CPR position decoding)
                              │
                              ▼
   [Task 04] PySpark cleaning  ──►  cleaned.parquet (196,648 rows)
                              │            │
              ┌───────────────┼────────────┼───────────────┐
              ▼               ▼            ▼                ▼
        [Task 05]        [Task 06]    [Task 07]        [Task 08]
        Spark SQL        features +   K-Means          SVD region→
        analytics        PCA (15 PC)  clustering        sensor recommender
              │               │            │                │
              └───────────────┴─────┬──────┴────────────────┘
                                     ▼
              [Task 09/10] Kafka stream + Spark Structured Streaming
                           (pre-trained K-Means applied per micro-batch)
                                     │
                                     ▼
              [Task 11] Graph mining — PageRank, degree, communities
                                     │
                                     ▼
              [Task 12] Metabase BI dashboard (SQLite backend)
```

---

## 4. Repository Structure

```
s22734/
├── main.py                       # end-to-end batch orchestrator (Tasks 02-12)
├── docker-compose.yml            # Kafka + Metabase services
├── requirements.txt              # Python dependencies
├── README.md                     # this file
│
├── scripts/
│   ├── config.py                 # shared paths and constants
│   ├── azure_storage/            # Task 03 — Azure Blob sync/upload/download
│   ├── data_acquisition/         # Task 02 — acquire + sample
│   ├── data_validation/          # Task 02 — validation report
│   ├── data_analysis/            # Task 03 — trajectory reconstruction
│   ├── data_processing/          # Task 04 (pipeline, eda) + Task 05 (sql_pipeline)
│   ├── feature_engineering/      # Task 06 — feature matrix + PCA
│   ├── clustering/               # Task 07 — K-Means + elbow method
│   ├── recommendation/           # Task 08 — SVD recommender
│   ├── streaming/                # Tasks 09/10 — producer, consumer, spark_streaming, train_stream_model
│   ├── graph/                    # Task 11 — graph mining / PageRank
│   └── dashboard/                # Task 12 — SQLite builder for Metabase
│
├── documentation/                # one task report per task (Tasks 02-12)
│   ├── task02_data_acquisition.md
│   ├── task03_data_storage.md
│   ├── task04_big_data_processing.md
│   ├── task05_large_scale_processing.md
│   ├── task06_feature_engineering.md
│   ├── task07_clustering.md
│   ├── task08_recommendation_systems.md
│   ├── task09_stream_processing.md
│   ├── task10_streaming_analytics.md
│   ├── task11_graph_mining.md
│   └── task12_visualization_bi.md
│
└── data_examples/                # representative outputs of each stage
    ├── trajectories/             # reconstructed flight paths
    ├── big_data_processing/      # cleaned.parquet, EDA plots, SQL analytics
    ├── feature_engineering/      # feature matrix + PCA variance
    ├── clustering/               # cluster assignments, profiles, plots
    ├── recommendation/           # recommendations + precision@k
    ├── streaming/                # Task 09 consumer outputs
    ├── streaming_analytics/      # Task 10 batch/window results + model
    ├── graph_mining/             # PageRank, degree, communities, graph image
    └── dashboard/                # adsb_dashboard.sqlite + chart screenshots
```

---

## 5. Tasks, Scripts, and Reports

| Task | Theme | Entry point | Report |
|------|-------|-------------|--------|
| 01 | Project proposal & dataset choice | (this README) | [task01](documentation/task01_project_proposal.md) |
| 02 | Data acquisition & validation | `scripts/data_acquisition/acquire.py`, `scripts/data_validation/validate.py` | [task02](documentation/task02_data_acquisition.md) |
| 03 | Cloud storage & trajectory reconstruction | `scripts/azure_storage/`, `scripts/data_analysis/trajectory.py` | [task03](documentation/task03_data_storage.md) |
| 04 | PySpark cleaning + EDA | `scripts/data_processing/pipeline.py`, `eda.py` | [task04](documentation/task04_big_data_processing.md) |
| 05 | Large-scale Spark SQL analytics | `scripts/data_processing/sql_pipeline.py` | [task05](documentation/task05_large_scale_processing.md) |
| 06 | Feature engineering + PCA | `scripts/feature_engineering/pipeline.py` | [task06](documentation/task06_feature_engineering.md) |
| 07 | K-Means clustering | `scripts/clustering/pipeline.py` | [task07](documentation/task07_clustering.md) |
| 08 | SVD recommendation system | `scripts/recommendation/pipeline.py` | [task08](documentation/task08_recommendation_systems.md) |
| 09 | Kafka stream processing | `scripts/streaming/producer.py`, `consumer.py` | [task09](documentation/task09_stream_processing.md) |
| 10 | Spark Structured Streaming + ML | `scripts/streaming/spark_streaming.py`, `train_stream_model.py` | [task10](documentation/task10_streaming_analytics.md) |
| 11 | Graph mining (PageRank) | `scripts/graph/graph_mining.py` | [task11](documentation/task11_graph_mining.md) |
| 12 | Visualisation & BI dashboard | `scripts/dashboard/build_sqlite.py` + Metabase | [task12](documentation/task12_visualization_bi.md) |

---

## 6. Research Questions — Honest Status

The original proposal was aircraft-centric. In practice the dataset is a very
short snapshot (a few seconds of one day), and the course tasks pushed the work
from analytical → ML → **sensor coverage and quality**. The aircraft-side
questions were therefore **simplified or only approached**, not fully solved.
This table is deliberately honest about that.

| # | Original question | Status | Reality |
|---|-------------------|--------|---------|
| 1 | Reconstruct full flight paths from raw messages | ◐ Partial / simplified | ~1,324 aircraft had a reconstructable trajectory (Task 03), but the sample spans only ~4 seconds — on a map these are **scattered points, not full flight paths**. |
| 2 | What does air traffic look like over a region/time window | ◐ Partial | Temporal and window aggregations exist (Tasks 05, 10); no interactive map, and the captured window is only ~4 seconds. |
| 3 | Which aircraft are climbing, cruising, or descending | ✗ Not solved | K-Means (Task 07) was used to **satisfy the clustering requirement**; it groups by signal/altitude/message-type and does **not** classify flight phase. `is_ascending`/`is_descending` features exist (Task 06) as a starting point only. |
| 4 | How reliable is the sensor network | ✅ Delivered | The project's real focus — signal quality, coverage, PageRank, communities, dashboard (Tasks 05, 11, 12). |
| 5 | Detect anomalous flight behaviour | ◐ Partial / foundation | Signal-quality flagging is in place; meaningful steep-descent anomaly detection is **not** delivered on a few-second snapshot — prepared as a foundation only. |

**In short:** of the five questions, **one (sensor reliability) is genuinely
delivered**; the rest are simplified approximations or prepared groundwork. The
project's honest contribution is a **clean, reproducible foundation** for a
future team to re-architect on the full dataset.

---

## 7. Key Results

> Numbers below are from the reproducible **300K-sample** run (`python main.py`),
> which cleans to **196,648 rows**. A larger 1M-record sample was also used at
> times, yielding ~600K cleaned rows; the canonical, committed pipeline uses the
> 300K sample.

- **Cleaning:** 300,000 raw rows → **196,648** cleaned message rows (~95% decode success).
- **Sensor network:** 187 active sensors; load is concentrated — the top sensor receives **2,334** distinct aircraft (≈16× the network average of ~146).
- **Clustering (Task 07):** K-Means **k=9** (elbow method), Silhouette **0.29** — groups by signal/altitude/message-type, used to satisfy the clustering task (not a flight-phase classifier).
- **Recommender (Task 08):** SVD region→sensor, Precision@5 = **0.168**.
- **Streaming (Task 10):** 5,000 messages over 5 micro-batches, 30-second tumbling windows, pre-trained K-Means applied per batch.
- **Graph (Task 11):** **21,596** nodes / **27,279** edges; PageRank top node received by **25** sensors; **47** sensor communities (largest 117 of 187, 35 isolated).
- **Dashboard (Task 12):** 6 Metabase panels covering all five result aspects.

---

## 8. Dataset Information

| Property          | Details                                                    |
|-------------------|------------------------------------------------------------|
| **Name**          | OpenSky Network — Raw Mode S / ADS-B Messages              |
| **Format**        | Apache Avro (schema: `org.opensky.avro.v2`)                |
| **Origin**        | OpenSky Network                                            |
| **URL**           | https://opensky-network.org/datasets/#raw/                 |
| **License**       | [ODbL 1.0](https://opendatacommons.org/licenses/odbl/1-0/) |
| **Time window**   | 2017-01-09 16:00:00 UTC (≈4.56-second snapshot)            |
| **Receiver types**| dump1090, OpenSky, Radarcape, SBS-3                        |

> **Size verification (Task 01):** the dataset is tabular and far exceeds the 10,000-row minimum required for a team of 2. The working sample is 300,000 raw Avro records, which decode and clean to **196,648 message-level rows** (verified by row count in the Task 04 pipeline). The full OpenSky source file is 20 GB+ (~9.5 million rows).

### Raw Avro Fields

| Field                | Type      | Description                                                    |
|----------------------|-----------|----------------------------------------------------------------|
| `sensorType`         | `string`  | Receiver software type (e.g. `dump1090`)                      |
| `sensorLatitude`     | `float?`  | Latitude of the ground receiver                                |
| `sensorLongitude`    | `float?`  | Longitude of the ground receiver                               |
| `sensorAltitude`     | `float?`  | Altitude of the ground receiver (meters)                       |
| `timeAtServer`       | `float`   | UTC Unix timestamp when the server received the message        |
| `timeAtSensor`       | `float?`  | UTC Unix timestamp recorded at the sensor                      |
| `timestamp`          | `float?`  | Internal hardware timestamp of the sensor                      |
| `rawMessage`         | `string`  | **Hex-encoded raw Mode S / ADS-B message** (the core payload) |
| `sensorSerialNumber` | `int`     | Unique identifier of the ground receiver station               |
| `RSSIPacket`         | `float?`  | Received signal strength of the full packet (dBm)             |
| `RSSIPreamble`       | `float?`  | Received signal strength of the preamble (dBm) — null in this dataset |
| `SNR`                | `float?`  | Signal-to-noise ratio (dB) — null in this dataset             |
| `confidence`         | `float?`  | Decoding confidence score (0–100) — null in this dataset      |

> Fields marked `?` are nullable — ground receivers often omit location metadata.

### Decoded Fields (extracted from `rawMessage` via `pyModeS`)

| Field             | Type     | Source (DF/TC)          | Description                                          |
|-------------------|----------|--------------------------|------------------------------------------------------|
| `ICAO`            | `string` | All messages             | Unique 24-bit aircraft hex ID (e.g. `394c0f`)        |
| `DF`              | `int`    | All messages             | Downlink Format — message category (see below)       |
| `TypeCode`        | `int`    | DF 17/18                 | ADS-B subtype (determines what data is inside)       |
| `Callsign`        | `string` | DF 17/18, TC 1–4         | Flight callsign / ICAO flight number (e.g. `TAP432`) |
| `Altitude_ft`     | `int`    | DF 17/18 TC 9–18, DF 20  | Barometric altitude in feet                          |
| `Speed_kt`        | `int`    | DF 17/18, TC 19          | Ground speed in knots                                |
| `Heading_deg`     | `float`  | DF 17/18, TC 19          | Track angle in degrees (0 = North, clockwise)        |
| `VertRate_fpm`    | `int`    | DF 17/18, TC 19          | Vertical rate in ft/min (positive = climbing)        |
| `SpeedType`       | `string` | DF 17/18, TC 19          | `GS` = Ground Speed, `TAS` = True Airspeed           |
| `Squawk`          | `string` | DF 5/21                  | 4-digit transponder code (`7700` = emergency)        |
| `SurfaceMovement` | `string` | DF 17/18, TC 5–8         | Indicates aircraft is on the ground                  |

#### Downlink Format (DF) Reference

| DF  | Meaning                                  |
|-----|------------------------------------------|
| 0   | Short air-air surveillance (ACAS/TCAS)   |
| 4   | Surveillance altitude reply              |
| 5   | Surveillance identity reply (Squawk)     |
| 11  | All-call reply                           |
| 17  | ADS-B long squitter *(most informative)* |
| 18  | TIS-B long squitter                      |
| 20  | Comm-B altitude reply                    |
| 21  | Comm-B identity reply                    |

---

## 9. Notes on Execution Environment

- **Local-first:** From Task 09 onward the project runs entirely locally via Docker Compose. The Azure subscription from Task 03 was a student account whose credit would have been exhausted by continuous cloud compute; the Blob Storage container remains the documented cloud source for the raw data.
- **Windows + PySpark:** PySpark runs in local mode without a Hadoop installation. Several steps use file-based / JVM-native workarounds (no `winutils.exe`, no Python-worker RDDs) to remain stable on Python 3.14 / Windows. Two harmless `winutils`/`NativeCodeLoader` warnings appear at each Spark startup.
- **Reproducibility:** `python main.py` rebuilds every batch artefact in `data_examples/` from the source sample with one command.
