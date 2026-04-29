# Task 04 — Big Data Processing

## 1. Pipeline Overview

This task implements a PySpark-based data processing pipeline for the OpenSky Network ADS-B dataset. The pipeline reads a 300,000-row Avro sample, decodes raw Mode S / ADS-B messages, applies a seven-step cleaning pipeline using PySpark DataFrames, writes a cleaned Parquet file, and then runs a full Exploratory Data Analysis (EDA) — all from a single script invocation.

| Property | Value |
|---|---|
| Processing engine | Apache Spark (PySpark) — local mode |
| Entry point | `scripts/data_processing/pipeline.py` |
| EDA script | `scripts/data_processing/eda.py` |
| Input | `data_big_data_processing/source/sample_300000.avro` |
| Output — cleaned data | `data_examples/big_data_processing/cleaned.parquet` |
| Output — EDA plots | `data_examples/big_data_processing/eda/` |

### 1.1 Repository structure for Task 04

The `data_big_data_processing/` directory is dedicated to this task and is fully separated from the `data_examples/` directory used by Tasks 01–03.

| Path | Task | Description |
|---|---|---|
| `data_examples/sample_5000.avro` | Task 02 | Small validation sample |
| `data_examples/sample_100000.avro` | Task 02 | Trajectory reconstruction sample |
| `data_examples/sample_300000.avro` | Task 02 | Original sample (also kept here for reference) |
| `data_examples/decoded_sample_15rows.csv` | Task 02 | ADS-B decoded output for validation |
| `data_examples/trajectories/` | Task 03 | Reconstructed flight trajectories |
| `data_big_data_processing/source/sample_300000.avro` | **Task 04** | Pipeline input — 300,000-row Avro sample |
| `data_examples/big_data_processing/cleaned.parquet` | **Task 04** | Cleaned dataset written by the pipeline |
| `data_examples/big_data_processing/eda/correlation_matrix.png` | **Task 04** | Pearson correlation heatmap (EDA condition 1) |
| `data_examples/big_data_processing/eda/distributions.png` | **Task 04** | Distribution histograms (EDA condition 2) |
| `data_examples/big_data_processing/eda/missing_values.png` | **Task 04** | Missing values overview (EDA condition 3) |

---

## 2. Input Data

### 2.1 Source

The input file is `sample_300000.avro` — a 300,000-row sample drawn from the full OpenSky Network ADS-B snapshot (`20170109_16_anonymized.avro`, 9 January 2017). Time range validation confirmed that the sample covers the first **4.56 seconds** of the capture window (16:00:00–16:00:04 UTC) — it is a high-density snapshot of global ADS-B traffic at that instant, not a recording of the full hour. The sample is stored in the Azure Blob Storage container provisioned in Task 03 and is also committed to the repository at `data_big_data_processing/source/` so that the pipeline can be run without Azure credentials.

| Property | Value |
|---|---|
| Azure Blob URL | `https://openskys22734.blob.core.windows.net/opensky-data/sample_300000.avro` |
| Local path | `data_big_data_processing/source/sample_300000.avro` |
| Format | Apache Avro |
| Rows | 300,000 |
| Columns (raw) | 13 |

### 2.2 Why a sample is used

The full dataset (`20170109_16_anonymized.avro`) is approximately 21 GB and contains roughly 9.5 million rows. Processing it locally requires approximately 40 minutes of Avro decoding time and exceeds the available RAM on a standard development machine. The 300,000-row sample (~3 % of the full dataset) retains the natural distribution of all ADS-B message types, sensor types, and signal strengths. The pipeline logic is identical for the sample and the full file — only the input path differs.

### 2.3 Raw schema (13 columns)

| Column | Type | Description |
|---|---|---|
| `sensorType` | string | Receiver hardware type (e.g. `mlat`, `adsb_icao`) |
| `sensorLatitude` | double | Ground station latitude (null if not reported) |
| `sensorLongitude` | double | Ground station longitude (null if not reported) |
| `sensorAltitude` | double | Ground station altitude in metres (null if not reported) |
| `timeAtServer` | double | Unix epoch timestamp (seconds) at the OpenSky server |
| `timeAtSensor` | double | Unix epoch timestamp (seconds) at the ground receiver |
| `timestamp` | double | Unix epoch (alias; equals `timeAtServer` for most records) |
| `rawMessage` | string | Raw hex-encoded Mode S / ADS-B payload |
| `sensorSerialNumber` | long | Unique sensor identifier |
| `RSSIPacket` | double | Received signal strength indicator (packet level) |
| `RSSIPreamble` | double | Preamble RSSI — always null in this dataset version |
| `SNR` | double | Signal-to-noise ratio — always null in this dataset version |
| `confidence` | double | Decoder confidence score — always null in this dataset version |

---

## 3. Processing Pipeline

The pipeline is implemented in `scripts/data_processing/pipeline.py` and runs seven sequential steps. EDA is executed automatically at the end while the Spark session is still alive.

### Step 1 — Read Avro and decode `rawMessage`

The Avro file is read using **fastavro** (not `spark-avro`, which is unavailable for PySpark 4.x on Maven). Records are loaded into a pandas DataFrame, then each `rawMessage` hex payload is decoded using **pyModeS** (`decode_message`). This produces additional columns: `ICAO`, `DF`, `TypeCode`, `Callsign`, `Altitude_ft`, `Speed_kt`, `Heading_deg`, `VertRate_fpm`, `SpeedType`, `Squawk`, `SurfaceMovement`, `DecodeError`.

Decoding is performed in pandas rather than via a PySpark UDF, which avoids JVM serialisation overhead and instability on Python 3.12+ / Windows.

### Step 2 — Drop always-null columns

`RSSIPreamble`, `SNR`, and `confidence` are dropped at the pandas stage before the DataFrame is handed to Spark. All three are 100 % null in this dataset version and contribute no information to any downstream analysis.

### Step 3 — pandas → Spark DataFrame via Apache Arrow

The decoded pandas DataFrame is converted to a PySpark DataFrame using Apache Arrow for zero-copy transfer. The Spark session is configured with `spark.sql.execution.arrow.pyspark.enabled = true`.

### Step 4 — Remove decode errors

Rows where `DecodeError IS NOT NULL` are filtered out. These are records whose `rawMessage` payload could not be parsed — typically truncated or corrupted Mode S frames. The `DecodeError` column is then dropped.

### Step 5 — Remove full-row duplicates

`dropDuplicates()` is applied across all columns. These are exact duplicate records, likely re-processed or retransmitted entries logged more than once by the OpenSky ingestion system.

### Step 6 — Deduplicate multilateration (keep best signal)

The OpenSky Network uses multilateration: the same aircraft broadcast is received by multiple ground stations simultaneously. After decoding, rows sharing the same `ICAO` and `timeAtServer` represent the same physical event seen by different receivers. A `Window` function partitions by `(ICAO, timeAtServer)` and orders by `RSSIPacket DESC`, keeping only the row with the strongest signal per event.

### Step 7 — Convert timestamps and write Parquet

A human-readable `timestamp_utc` column is added via `from_unixtime(timeAtServer)`. The cleaned DataFrame is then collected to pandas and written as a single Parquet file using `pandas.to_parquet()` (via pyarrow). This approach avoids the `HADOOP_HOME` / `winutils.exe` requirement that Spark's native `write.parquet()` requires on Windows.

Output: `data_examples/big_data_processing/cleaned.parquet`

---

## 4. Exploratory Data Analysis (EDA)

EDA is implemented in `scripts/data_processing/eda.py` and is called automatically at the end of `pipeline.py` on the cleaned Spark DataFrame, before the Spark session is stopped. It can also be run standalone against any Parquet file:

```bash
python scripts/data_processing/eda.py --parquet data_examples/big_data_processing/cleaned.parquet
```

All three required EDA conditions are satisfied.

### 4.1 Condition 1 — Correlation Analysis (Pearson)

Numeric columns are auto-detected from the Spark schema (`DoubleType`, `LongType`, `IntegerType`). A Pearson correlation matrix is computed on up to 200,000 rows after converting to pandas. The result is rendered as a seaborn heatmap and saved to `data_examples/big_data_processing/eda/correlation_matrix.png`.

**Key findings:**
- `sensorLatitude` and `sensorLongitude` show moderate positive correlation (r ≈ 0.59) — ground stations cluster geographically, so latitude and longitude co-vary within regional receiver networks.
- Time fields (`timeAtServer`, `timeAtSensor`, `timestamp`) are near-independent of all other numeric fields — all records fall within a 4.56-second window so there is no meaningful temporal variation in this sample.
- No meaningful correlation exists between `RSSIPacket` and geographic position — signal quality is driven by local RF conditions at each receiver, not by location.

### 4.2 Condition 2 — Summary Statistics and Distributions

Descriptive statistics (`count`, `mean`, `std`, `min`, `25%`, `50%`, `75%`, `max`) are computed for all numeric columns via `df.select(numeric_cols).toPandas().describe()`. Value counts for the categorical column `sensorType` are computed using a Spark `groupBy`. Distribution histograms with mean / median / std overlays are saved to `data_examples/big_data_processing/eda/distributions.png` for `timeAtSensor`, `RSSIPacket`, and `sensorSerialNumber`.

**Key findings:**

| Column | Observation |
|---|---|
| `RSSIPacket` | Mean 74.7, median 61.0, std 52.0 — right-skewed distribution; most packets arrive at moderate signal strength with a secondary cluster around 180–200 from nearby high-power receivers |
| `timeAtSensor` | Bimodal distribution with a large spike near zero — sensors without local clocks report relative offsets rather than absolute Unix timestamps |
| `sensorSerialNumber` | Very high standard deviation (~944M) — serial numbers span the full int32 range including negative values, which are valid OpenSky sensor IDs |
| `sensorType` | `mlat` dominates, followed by `adsb_icao` — most records are multilateration messages, not direct ADS-B |

### 4.3 Condition 3 — Missing Values and Duplicates

Per-column null counts are computed using PySpark filter aggregations. A two-panel bar chart (count and percentage, with colour coding: green = 0 %, yellow = 0–20 %, orange = 20–50 %, red > 50 %) is saved to `data_examples/big_data_processing/eda/missing_values.png`.

**Missing values (cleaned dataset):**

| Column | Missing % | Assessment |
|---|---|---|
| `SurfaceMovement` | ~99.9 % | ADS-B surface movement only in DF=28/29 messages — structurally sparse |
| `Callsign` | ~99.9 % | Only in DF=17/18 identification messages — most messages do not carry callsign |
| `Squawk` | ~96.0 % | Only in DF=5/21 surveillance replies — rare in this capture window |
| `Speed_kt`, `Heading_deg`, `VertRate_fpm`, `SpeedType` | ~91.9 % | Only in DF=17/18 velocity messages |
| `TypeCode` | ~81.4 % | Only set when DF=17/18 carries a recognised type code |
| `Altitude_ft` | ~79.8 % | Altitude only in altitude-reply and extended squitter messages |
| `sensorLatitude`, `sensorLongitude`, `sensorAltitude` | ~42.7 % | Not all ground stations report their own location |
| `ICAO` | ~0.2 % | A small number of short-frame messages carry no ICAO address |
| `RSSIPacket`, `timeAtSensor` | ~1.4 % | Sensors without local RF measurement hardware |
| All other columns | 0 % | Complete |

High missingness in decoded flight-performance fields is **structurally expected**, not a data quality problem. The OpenSky dataset consists predominantly of short Mode S squawks (DF=4/5/11/20/21) that carry only an ICAO address and altitude reply. Only extended squitter messages (DF=17/18, ~8 % of this sample) carry speed, heading, callsign, and surface movement data.

**Duplicates (cleaned dataset):**

| Check | Count | Assessment |
|---|---|---|
| Full-row duplicates (before step 5) | ~1,300 | Removed by `dropDuplicates()` |
| Multilateration duplicates (before step 6) | Variable | Removed by window deduplication — one row per `(ICAO, timeAtServer)` |
| Remaining duplicates after cleaning | 0 | Dataset is fully deduplicated |

---

## 5. Transformations

The following operations demonstrate Spark DataFrame / MapReduce-style processing and are directly relevant to ADS-B sensor network analysis:

| # | Operation | Spark construct | Rationale |
|---|---|---|---|
| 1 | Decode `rawMessage` → structured fields | pandas UDF equivalent (applied before Spark) | Extracts ICAO, DF, altitude, speed, heading from raw hex payload — converts an opaque byte field into queryable columns |
| 2 | Drop structurally-null columns | pandas `drop()` before Arrow transfer | Eliminates `RSSIPreamble`, `SNR`, `confidence` which are 100 % null in this dataset version and add no analytical value |
| 3 | Filter decode errors | `df.filter(col("DecodeError").isNull())` | Removes rows where the Mode S decoder could not parse the payload — ensures downstream analytics operate on valid decoded data only |
| 4 | Deduplication | `dropDuplicates()` | Removes exact duplicates from re-processing artefacts |
| 5 | Multilateration deduplication | `Window.partitionBy("ICAO", "timeAtServer").orderBy(col("RSSIPacket").desc())` | Groups co-located observations of the same broadcast by aircraft and time, retaining only the strongest-signal receiver — a MapReduce-style aggregation per key |
| 6 | Timestamp conversion | `F.from_unixtime(col("timeAtServer"))` | Converts Unix epoch to human-readable UTC string for time-series use in downstream tasks |

---

## 6. Cleaning Pipeline Summary

| Step | Operation | Rows removed | Rationale |
|---|---|---|---|
| 1 | Drop `RSSIPreamble`, `SNR`, `confidence` | — (column drop) | 100 % null — no information content |
| 2 | Filter `DecodeError IS NOT NULL` | Variable (~5–10 %) | Corrupted or truncated Mode S frames that cannot be decoded |
| 3 | `dropDuplicates()` | ~1,300 | Exact duplicate records from ingestion re-processing |
| 4 | Multilateration dedup (best `RSSIPacket` per `ICAO + timeAtServer`) | Variable | Retains one observation per broadcast event — the strongest-signal receiver |

---

## 7. Output

### 7.1 Files

| File | Format | Description |
|---|---|---|
| `data_examples/big_data_processing/cleaned.parquet` | Parquet (pyarrow, single file) | Full cleaned and decoded dataset |
| `data_examples/big_data_processing/eda/correlation_matrix.png` | PNG | Pearson correlation heatmap — EDA condition 1 |
| `data_examples/big_data_processing/eda/distributions.png` | PNG | Distribution histograms with stats overlay — EDA condition 2 |
| `data_examples/big_data_processing/eda/missing_values.png` | PNG | Missing values count and % by column — EDA condition 3 |

### 7.2 Output schema

| Column | Type | Origin |
|---|---|---|
| `sensorType` | string | Raw |
| `sensorLatitude` | double | Raw |
| `sensorLongitude` | double | Raw |
| `sensorAltitude` | double | Raw |
| `timeAtServer` | double | Raw |
| `timeAtSensor` | double | Raw |
| `timestamp` | double | Raw |
| `sensorSerialNumber` | long | Raw |
| `RSSIPacket` | double | Raw |
| `ICAO` | string | Decoded from `rawMessage` |
| `DF` | integer | Decoded — Downlink Format (message type identifier) |
| `TypeCode` | integer | Decoded — ADS-B message type code (null for non-DF17/18) |
| `Callsign` | string | Decoded — aircraft callsign (null for most message types) |
| `Altitude_ft` | double | Decoded — barometric altitude (null for non-altitude messages) |
| `Speed_kt` | double | Decoded — ground speed in knots (null for non-velocity messages) |
| `Heading_deg` | double | Decoded — track angle in degrees (null for non-velocity messages) |
| `VertRate_fpm` | double | Decoded — vertical rate in feet per minute |
| `SpeedType` | string | Decoded — speed reference type (ground speed / airspeed) |
| `Squawk` | string | Decoded — transponder squawk code (null for most message types) |
| `SurfaceMovement` | string | Decoded — surface movement data (null for airborne messages) |
| `timestamp_utc` | string | Transformation — human-readable UTC from `timeAtServer` |

---

## 8. How to Run

### 8.1 Prerequisites

| Requirement | Version |
|---|---|
| Python | 3.10 or later |
| Java | 11 or 17 (`JAVA_HOME` must be set) |
| Dependencies | `pip install -r requirements.txt` |

Key packages: `pyspark`, `fastavro`, `pyModeS`, `pandas`, `pyarrow`, `matplotlib`, `seaborn`, `tqdm`, `requests`, `python-dotenv`, `azure-storage-blob`.

### 8.2 Run the full pipeline (pipeline + EDA)

```bash
# From the project root (s22734/)
python scripts/data_processing/pipeline.py
```

Default input: `data_big_data_processing/source/sample_300000.avro`

To use a different sample size or a blob URL:

```bash
python scripts/data_processing/pipeline.py --sample 5000
python scripts/data_processing/pipeline.py --url https://openskys22734.blob.core.windows.net/opensky-data/sample_300000.avro
```

### 8.3 Run EDA only (on existing cleaned Parquet)

```bash
python scripts/data_processing/eda.py
# or with a custom path:
python scripts/data_processing/eda.py --parquet data_examples/big_data_processing/cleaned.parquet
```

### 8.4 Run via the pipeline orchestrator

```bash
python main.py
```

`main.py` runs all tasks in order. Step 4 invokes the pipeline script automatically.

---

## 9. Assumptions and Limitations

1. **Local Spark mode.** The pipeline runs in `local[*]` mode using all available CPU cores. No cluster setup is required. The same script can be submitted to Azure Databricks or Azure Synapse by changing only the Spark session configuration and input path.
2. **Sample, not full dataset.** The full 21 GB Avro file (`raw/20170109_16_anonymized.avro`) is available in Azure Blob Storage but is not processed locally due to decode time and memory constraints. The pipeline is designed to scale — replacing the input path is the only change required.
3. **Parquet via pyarrow.** Spark's native `write.parquet()` requires `winutils.exe` on Windows (`HADOOP_HOME` must be set). To eliminate this dependency, the cleaned DataFrame is collected to pandas and written with `pandas.to_parquet()`, which produces a standards-compliant Parquet file readable by Spark, DuckDB, pandas, and any Arrow-compatible tool.
4. **High-missingness decoded columns are retained.** Fields such as `Speed_kt`, `Callsign`, and `SurfaceMovement` are 80–100 % null in the cleaned output because they are only populated by specific ADS-B extended squitter messages (DF=17/18), which account for approximately 8 % of this sample. These columns are retained for completeness and for use in downstream tasks (aggregation, ML) that may filter specifically for extended squitter records.
5. **Reproducibility.** All pipeline steps use fixed rules with no random elements. Running the pipeline twice on the same input produces identical output.
