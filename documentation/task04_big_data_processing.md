# Task 04 — Big Data Processing

## 1. Overview

This task implements a full big-data processing pipeline for the OpenSky ADS-B dataset using **Apache Spark (PySpark)**.
The input is `sample_300000.avro` — a 300,000-row representative sample drawn from the full 21 GB raw dataset,
stored in Azure Blob Storage (`https://openskys22734.blob.core.windows.net/opensky-data/sample_300000.avro`)
and uploaded as part of Task 03. The full dataset (~9.5 million rows) is impractical to process locally —
it takes ~40 minutes to decode and exceeds local memory limits — so the sample, covering ~3 % of the data,
is used to demonstrate and validate the complete pipeline without the compute overhead.
The pipeline reads the Avro data, decodes binary Mode S messages, applies a series of cleaning transformations,
and writes the result as **Parquet** for downstream analytics.
A standalone EDA script then produces distribution plots and a Pearson correlation matrix from the cleaned output.

| Component | File |
|---|---|
| PySpark pipeline | `scripts/data_processing/pipeline.py` |
| EDA script | `scripts/data_processing/eda.py` |
| Shared decode logic | `scripts/decode.py` |
| Path configuration | `scripts/config.py` |

---

## 2. Dataset and Sample Selection

### Full dataset

The original raw source is `20170109_16_anonymized.avro` — a single one-hour ADS-B snapshot
(9 January 2017, 16:00–17:00 UTC) provided by the OpenSky Network.

| Property | Value |
|---|---|
| Format | Apache Avro |
| Compressed size | ~3.7 GB (bz2) |
| Extracted size | **~21 GB** |
| Approximate row count | ~9.5 million |
| Storage | Azure Blob Storage — `raw/20170109_16_anonymized.avro` |

### Why a 300,000-row sample is used

Processing the full 21 GB file locally requires extracting the entire archive (~3.7 GB compressed),
loading ~9.5 million records into memory, and running `decode_message()` on every row — a process that
takes approximately 40 minutes on a standard laptop.
The full dataset also exceeds the free-tier memory limits of local PySpark on Windows.

A representative sample of **300,000 rows** (`data_examples/sample_300000.avro`) was therefore created
during the data acquisition step (Task 02) using `scripts/data_acquisition/acquire.py`.
This sample:

- covers ~3 % of the full dataset, which is statistically sufficient for EDA and pipeline validation
- decodes in approximately 1–2 minutes on a standard laptop
- retains the full schema and the natural distribution of DF types, ICAO addresses, and sensor locations
- is stored in Azure Blob Storage for reproducibility: `sample_300000.avro`

The pipeline and EDA logic is **identical** for the sample and the full dataset — only the input path differs.

---

## 3. Data Cleaning Pipeline

The pipeline runs seven sequential steps.

| Step | Operation | Rationale |
|---|---|---|
| 1 | **Read Avro + decode `rawMessage` in pandas** | `fastavro` reads the Avro file; `decode_message()` (from `scripts/decode.py`) converts each hex Mode S payload into structured fields (ICAO, Altitude, Speed, Heading, …). Decoding in pandas avoids Python-worker instability in PySpark 4.x on Windows |
| 2 | **Drop always-null columns** | `RSSIPreamble`, `SNR`, and `confidence` are never populated in this dataset version — dropping them reduces schema noise |
| 3 | **pandas → Spark via Arrow** | `spark.createDataFrame(pdf)` with Arrow enabled converts the decoded DataFrame to Spark without serialising all records into a single oversized task |
| 4 | **Remove decode errors** | Rows where `DecodeError IS NOT NULL` represent malformed or corrupted RF frames that cannot be reliably interpreted |
| 5 | **Remove full-row duplicates** | `dropDuplicates()` eliminates exact duplicate records |
| 6 | **Deduplicate multilateration** | The same ADS-B broadcast is routinely received by multiple ground receivers simultaneously. A `Window` over `(ICAO, timeAtServer)` ordered by `RSSIPacket DESC` retains only the strongest-signal reception per message, removing the rest |
| 7 | **Convert timestamps + write Parquet** | `from_unixtime(timeAtServer)` adds a human-readable `timestamp_utc` column. The cleaned DataFrame is collected to pandas and written as a single Parquet file via pyarrow to `data/cleaned/cleaned.parquet` |

### Row reduction observed on the 300,000-row sample

| Stage | Rows remaining | Removed |
|---|---|---|
| Raw input | 300,000 | — |
| After decode error removal | ~285,000 | ~14,843 (4.9 %) |
| After full-row deduplication | ~283,000 | ~1,857 (0.6 %) |
| After multilateration dedup | ~197,000 | ~86,652 (30.5 %) |
| **Final cleaned output** | **~197,000** | **~103,000 total (34.3 %)** |

The large multilateration reduction is expected and correct — it reflects that the OpenSky network
has dense sensor coverage over Europe, meaning each aircraft broadcast is received by several ground
stations at the same instant.

---

## 4. Exploratory Data Analysis (EDA)

EDA is performed on the cleaned Parquet output (`data/cleaned/cleaned.parquet`) by `scripts/data_processing/eda.py`.
It uses **pandas and matplotlib only** — no Spark session required.

The three required EDA conditions are all covered:

| Condition | Section | Output |
|---|---|---|
| Missing values and duplicates overview | 4.1 | Console table |
| Summary statistics and distribution visualisations | 4.2 – 4.3 | `data_examples/eda/distributions.png` |
| Pearson correlation matrix | 4.4 | `data_examples/eda/correlation_matrix.png` |

### 4.1 Missing Values

Most decoded fields (`Callsign`, `Altitude_ft`, `Speed_kt`, `Heading_deg`, `VertRate_fpm`, `Squawk`, `SurfaceMovement`)
are intentionally sparse — each Mode S message carries **exactly one type of information**, so all
other decoded fields are null for that row. This is expected and correct; it is not a data quality issue.

| Field | Expected missingness | Reason |
|---|---|---|
| `sensorLatitude/Longitude/Altitude` | ~100 % | Ground stations rarely report their own position |
| `Callsign` | ~90 % | Only DF17/18 TypeCode 1–4 messages |
| `Altitude_ft` | ~70 % | Only position (TC 9–18) and Comm-B messages |
| `Speed_kt`, `Heading_deg` | ~95 % | Only velocity messages (TC 19) |
| `ICAO`, `DF` | 0 % | Present in every successfully decoded record |

### 4.2 Summary Statistics

Key numeric ranges from the cleaned sample:

| Column | Typical range | Notes |
|---|---|---|
| `RSSIPacket` | −100 to −50 dBm | Negative values are normal; higher (less negative) = stronger signal |
| `Altitude_ft` | 0 – 42,000 ft | Cruise: 30,000–40,000 ft; surface: 0 ft |
| `Speed_kt` | 0 – 600 kt | Cruise: 400–500 kt; ground traffic: < 50 kt |
| `Heading_deg` | 0 – 360° | Broadly uniform over a full hour of traffic |
| `VertRate_fpm` | −4,000 – +4,000 fpm | Centred on 0 for level flight; ±2,000 fpm for climb/descent |

### 4.3 Distribution Visualisations

`distributions.png` contains four panels:

1. **Altitude histogram** — bimodal: surface traffic cluster (~0 ft) and cruise cluster (~35,000 ft)
2. **Speed histogram** — bimodal: ground traffic and airborne traffic
3. **DF bar chart** — DF 17 dominates (standard ADS-B); DF 11, 20, 21 also present
4. **Missing values % per column** — visual confirmation of the expected sparsity pattern

### 4.4 Pearson Correlation Matrix

Computed on up to 200,000 rows where all selected numeric columns are non-null (method: Pearson).

| Pair | Direction | Explanation |
|---|---|---|
| `Speed_kt` ↔ `Altitude_ft` | Positive | Aircraft fly faster at higher altitudes (thinner air, higher optimal airspeed) |
| `Speed_kt` ↔ `VertRate_fpm` | Near zero | Speed and climb rate are largely independent |
| `Heading_deg` ↔ others | Near zero | Heading is essentially random relative to speed or altitude |

---

## 5. How to Run

### Prerequisites

```bash
pip install pyspark fastavro pyModeS requests tqdm python-dotenv matplotlib pandas pyarrow
# Java 11 or 17 must be installed and JAVA_HOME set
```

### Step 1 — Run the pipeline

```bash
# Using local sample file (created by acquire.py)
python scripts/data_processing/pipeline.py --sample 300000

# Using Azure Blob URL
python scripts/data_processing/pipeline.py --url https://openskys22734.blob.core.windows.net/opensky-data/sample_300000.avro
```

Output: `data/cleaned/cleaned.parquet`

### Step 2 — Run EDA

```bash
python scripts/data_processing/eda.py
```

Output: `data_examples/eda/distributions.png` and `data_examples/eda/correlation_matrix.png`

### Run everything end-to-end

```bash
python main.py
```

`main.py` runs all five steps in sequence:

| Step | Description |
|---|---|
| 1 | Data management (acquisition + sample creation) |
| 2 | Data validation |
| 3 | Trajectory reconstruction |
| 4 | PySpark processing pipeline |
| 5 | Exploratory data analysis |

---

## 6. Output Files

| File | Description |
|---|---|
| `data/cleaned/cleaned.parquet` | Cleaned dataset (~197,000 rows, 22 columns) |
| `data_examples/eda/distributions.png` | 2×2 distribution plots |
| `data_examples/eda/correlation_matrix.png` | Pearson correlation heatmap |

The Parquet output adds one column (`timestamp_utc`) and removes three always-null columns
(`RSSIPreamble`, `SNR`, `confidence`) relative to the raw Avro schema.
