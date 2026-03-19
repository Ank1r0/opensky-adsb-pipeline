# Task 02 — Data Acquisition and Preliminary Quality Evaluation

For full dataset description, schema, and field reference see [`README.md`](../README.md).

## 1. Data Acquisition Pipeline

The acquisition is fully automated through `main.py` (Step 1) which calls three functions from `scripts/data_acquisition/acquire.py`:

1. **`check_and_download()`** — Downloads the `.bz2` file from the OpenSky S3 bucket. Skips if the `.avro` or `.bz2` already exists.
2. **`check_and_extract()`** — Decompresses `.bz2` to `.avro`. Skips if `.avro` already exists.
3. **`check_and_create_sample(size)`** — Reads the first `size` records from the full `.avro` and writes them to `data_examples/sample_{size}.avro`. Skips if the sample already exists.

All steps are idempotent — re-running the pipeline does not re-download or re-extract.

### Sample data location

| Artifact | Path |
|---|---|
| Full dataset (compressed) | `data/20170109_16_anonymized.avro.bz2` |
| Full dataset (extracted) | `data/20170109_16_anonymized.avro` |
| Sample file | `data_examples/sample_100000.avro` |
| Decoded sample (15 rows) | `data_examples/decoded_sample_15rows.csv` |
| Trajectory CSV | `data_examples/trajectories/trajectories_sample_100000.csv` |

The `data_examples/` folder contains representative samples that can be inspected without downloading the full dataset.

The decoded sample (`decoded_sample_15rows.csv`) shows 15 fully decoded rows with all raw Avro fields and the fields extracted from `rawMessage` by `pyModeS` (ICAO, DF, TypeCode, Altitude, Speed, etc.). This file provides a quick human-readable view of the complete data structure. It can be regenerated with:

```bash
python scripts/generate_decoded_sample.py
```

## 2. Preliminary Data Quality Evaluation

The validation is performed by `scripts/data_validation/validate.py`, called as Step 2 of `main.py`. The script is fully reproducible: running `python main.py` regenerates the same report. The dataset is **tabular** (one row per received message), so the checks follow the tabular data validation requirements.

### 2.1 Missing Values

The validation script calls `check_missing()`, which counts null values per column across all 100,000 rows.

| Column | Missing | % | Assessment |
|---|---|---|---|
| `sensorType` | 0 | 0.0% | Complete |
| `sensorLatitude` | 47,497 | 47.5% | Expected — not all sensors report location |
| `sensorLongitude` | 47,497 | 47.5% | Same as latitude — consistently paired |
| `sensorAltitude` | 47,497 | 47.5% | Same as above |
| `timeAtServer` | 0 | 0.0% | Complete |
| `timeAtSensor` | 921 | 0.9% | Minor — a few sensors lack local clocks |
| `timestamp` | 0 | 0.0% | Complete |
| `sensorSerialNumber` | 0 | 0.0% | Complete |
| `RSSIPacket` | 921 | 0.9% | Minor — same sensors missing `timeAtSensor` |
| `RSSIPreamble` | 100,000 | 100.0% | Entirely null — field not populated in this dataset |
| `SNR` | 100,000 | 100.0% | Entirely null — field not populated in this dataset |
| `confidence` | 100,000 | 100.0% | Entirely null — field not populated in this dataset |
| `DF` | 0 | 0.0% | Complete |
| `ICAO` | 167 | 0.2% | Minor — some messages could not yield an ICAO |
| `Altitude_ft` | 81,366 | 81.4% | Expected — only position/Comm-B messages carry altitude |
| `DecodeError` | 94,852 | 94.9% | Null when decoding succeeds (i.e., 94.9% decoded OK) |
| `TypeCode` | 84,480 | 84.5% | Expected — only ADS-B (DF 17/18) messages have a TypeCode |
| `Speed_kt` | 93,278 | 93.3% | Expected — only TC 19 (velocity) messages carry speed |
| `Heading_deg` | 93,278 | 93.3% | Same as speed |
| `VertRate_fpm` | 93,282 | 93.3% | Same as speed |
| `SpeedType` | 93,278 | 93.3% | Same as speed |
| `Callsign` | 99,220 | 99.2% | Expected — only TC 1–4 (identification) messages carry callsign |
| `Squawk` | 96,331 | 96.3% | Expected — only DF 5 messages carry squawk codes |
| `SurfaceMovement` | 99,958 | 100.0% | Expected — very few surface position messages |

**Key finding:** The high missing rates in decoded fields (`Altitude_ft`, `Speed_kt`, `Callsign`, etc.) are **structurally expected**, not data quality issues. Each Mode S message type carries only specific fields. The three entirely null columns (`RSSIPreamble`, `SNR`, `confidence`) are not populated in this version of the OpenSky dataset and can be excluded from downstream analysis.

### 2.2 Duplicates

The validation script calls `check_duplicates()`, which checks for:

- **Full-row duplicates** (all columns identical)
- **ICAO + timeAtServer duplicates** (same aircraft, same server timestamp)

| Check | Count | Assessment |
|---|---|---|
| Full-row duplicates | 515 | 0.5% — likely the same message received by multiple sensors |
| ICAO + timeAtServer duplicates | 32,632 | 32.6% — expected in a multi-sensor network (multiple ground stations receive the same broadcast) |

**Key finding:** Duplicates are an inherent property of the multi-receiver OpenSky architecture, not a data error. Each transponder broadcast can be received by several sensors simultaneously. Downstream analysis (e.g., trajectory reconstruction) groups by ICAO and uses timestamps to pair messages, which naturally handles this.

### 2.3 Consistency and Range Checks

The validation script calls `check_ranges()`, which verifies:

| Check | Rule | Violations | Result |
|---|---|---|---|
| `timeAtServer` in expected range | Unix timestamp within Jan 9, 2017 window (`1,483,900,000` – `1,484,000,000`) | 0 | Pass |
| `sensorLatitude` valid | Between -90 and 90 (non-null values only) | 0 | Pass |
| `sensorLongitude` valid | Between -180 and 180 (non-null values only) | 0 | Pass |

All numeric fields fall within expected ranges.

### 2.4 Decode Quality

The validation script calls `check_decode_quality()`, which measures how many raw hex messages could be successfully parsed by `pyModeS`.

| Metric | Value |
|---|---|
| Total rows | 100,000 |
| Successfully decoded | 94,852 (94.9%) |
| Decode errors | 5,148 (5.1%) |

**DF (Downlink Format) distribution:**

| DF | Count | % | Message type |
|---|---|---|---|
| 0 | 18,513 | 18.5% | Short air-air surveillance (ACAS) |
| 4 | 10,933 | 10.9% | Surveillance altitude reply |
| 5 | 3,676 | 3.7% | Surveillance identity reply (squawk) |
| 11 | 33,176 | 33.2% | All-call reply (Mode S acquisition) |
| 16 | 1,080 | 1.1% | Long air-air surveillance (ACAS) |
| 17 | 15,332 | 15.3% | ADS-B extended squitter |
| 18 | 188 | 0.2% | Extended squitter (non-transponder) |
| 19 | 165 | 0.2% | Military extended squitter |
| 20 | 11,794 | 11.8% | Comm-B altitude reply |
| 21 | 5,141 | 5.1% | Comm-B identity reply |
| 24 | 2 | 0.0% | Comm-D (extended length) |

**Key finding:** The 94.9% decode success rate is good for raw RF-captured data. The 5.1% failures are expected from bit errors in over-the-air reception. The DF distribution shows a healthy mix of message types, with DF 11 (acquisition squitter) and DF 17 (ADS-B) being the most common — consistent with normal European airspace traffic.

## 3. Trajectory Reconstruction Output

Step 3 of the pipeline (`scripts/data_analysis/trajectory.py`) filters ADS-B position messages (DF 17/18, TypeCode 9–18) and decodes CPR (Compact Position Reporting) pairs into geographic coordinates.

| Metric | Value |
|---|---|
| Position messages extracted | 6,840 out of 100,000 records |
| Aircraft with trajectories | 604 |
| Total decoded position points | 3,238 |
| Points per aircraft | min = 2, max = 31, avg = 5 |

The output CSV (`data_examples/trajectories/trajectories_sample_100000.csv`) contains columns: `icao`, `time`, `lat`, `lon`, `alt_ft`.

**Note:** The relatively low point count per aircraft (avg 5) is expected for a 100,000-record sample of a single hour. The full dataset would yield significantly longer trajectories.

## 4. Assumptions and Limitations

1. **Sample-based validation.** The quality checks were run on a 100,000-record sample (first records from the file), not the full dataset. Results are representative but not exhaustive.
2. **Structural nulls vs. quality nulls.** Most missing values are structurally expected (each message type carries only its specific fields). The truly concerning missing values are limited to sensor metadata (`sensorLatitude/Longitude/Altitude` at 47.5%).
3. **Duplicate definition.** Multi-sensor duplicates are a feature of the OpenSky architecture. Whether to deduplicate depends on the analysis goal — sensor coverage analysis benefits from keeping them, while trajectory reconstruction inherently handles them.
4. **Decode errors.** The 5.1% error rate is typical for raw RF data and does not indicate a dataset problem. These messages are excluded from downstream analysis.
5. **CPR decoding anchor.** Trajectory position decoding uses a fixed reference point (48.0 N, 8.0 E — Central Europe). This is appropriate for this dataset but would need adjustment for data from other regions.
6. **Reproducibility.** All results can be regenerated by running `python main.py` from the `s22734/` directory. The pipeline is idempotent and requires only the initial download from the OpenSky S3 bucket.
