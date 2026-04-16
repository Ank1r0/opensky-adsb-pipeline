# Task 06 — Feature Engineering

## 1. Pipeline Overview

This task transforms the cleaned ADS-B dataset produced in Task 04/05 into a machine-learning-ready feature matrix. The pipeline applies feature extraction, categorical encoding, numeric normalisation, and PCA dimensionality reduction. The resulting feature matrix is the primary input for the clustering (Task 07) and classification (Task 08) tasks.

| Property | Value |
|---|---|
| Processing engine | Python — pandas, scikit-learn |
| Script | `scripts/feature_engineering/pipeline.py` |
| Input | `data_examples/big_data_processing/cleaned.parquet` |
| Output | `data_examples/feature_engineering/` |
| Input rows | 621,440 |
| Input columns | 23 |
| Output shape | 621,440 × 15 (PCA components) |

---

## 2. Input Data

The input is the cleaned Parquet file produced by the Task 04/05 pipeline. It contains one row per ADS-B message received by the OpenSky sensor network, covering 1,000,000 raw messages reduced to 621,440 after cleaning (decode errors, duplicates, and multilateration deduplication removed).

| Property | Value |
|---|---|
| File | `data_examples/big_data_processing/cleaned.parquet` |
| Raw rows | 1,000,000 |
| Cleaned rows | 621,440 |
| Columns | 23 |
| Source | OpenSky Network ADS-B snapshot — 9 January 2017, 16:00 UTC |

### 2.1 Column inventory

| Column | Type | Notes |
|--------|------|-------|
| `sensorType` | categorical | 4 values: dump1090, OpenSky, Radarcape, SBS-3 |
| `sensorLatitude`, `sensorLongitude`, `sensorAltitude` | numeric | Ground station position; ~43% null (sensors without known coordinates) |
| `timeAtServer`, `timeAtSensor`, `timestamp` | numeric | Timing fields; `timeAtSensor` is the signal propagation delay in microseconds |
| `sensorSerialNumber` | numeric ID | High-cardinality identifier; not a measurable feature |
| `RSSIPacket` | numeric | Received signal strength (0–255) |
| `DF` | numeric | Downlink format code |
| `ICAO` | string | Aircraft identifier (23k+ unique values) |
| `TypeCode` | numeric | ADS-B message type (determines which fields are populated per row) |
| `Altitude_ft` | numeric | Aircraft altitude; populated only for TypeCode 9–18 messages |
| `Speed_kt`, `Heading_deg`, `VertRate_fpm`, `SpeedType` | numeric/categorical | Velocity data; populated only for TypeCode 19 messages |
| `aircraft_lat`, `aircraft_lon` | numeric | Aircraft position decoded via CPR using sensor coordinates as reference; populated for ~4.5% of rows |
| `Callsign`, `Squawk`, `SurfaceMovement` | string | Sparse fields (96–99% null) |
| `timestamp_utc` | string | Human-readable timestamp; redundant with `timeAtServer` |

---

## 3. Feature Extraction and Engineering

### 3.1 Columns dropped

The following columns were removed before feature engineering because they carry no usable signal for the ML tasks:

| Column | Reason |
|--------|--------|
| `SurfaceMovement` | 99.9% null; single value where populated |
| `Callsign` | 99% null |
| `Squawk` | 96% null |
| `timestamp_utc` | Redundant with `timeAtServer` |
| `ICAO` | 23,000+ unique aircraft identifiers — used as a group key in Task 07, not as a feature |
| `sensorSerialNumber` | High-cardinality serial number — not a measurable quantity |

### 3.2 Derived features

Five new features were engineered from existing columns to make implicit information explicit:

| Feature | Formula | Purpose |
|---------|---------|---------|
| `has_position` | 1 if `aircraft_lat` is not null, else 0 | Flags rows that carry decoded aircraft coordinates; turns sparsity into a signal for the ML model |
| `has_velocity` | 1 if `Speed_kt` is not null, else 0 | Flags TypeCode 19 (velocity) messages |
| `is_descending` | 1 if `VertRate_fpm` < −500, else 0 | Direct indicator for descent phase; relevant for landing vs. emergency classification |
| `is_ascending` | 1 if `VertRate_fpm` > 500, else 0 | Direct indicator for climb phase |
| `sensor_aircraft_dist_km` | Haversine distance between sensor and aircraft coordinates | Measures how far the sensor detected the aircraft; relevant for coverage and hotspot analysis |

**Why these features matter for the project ML goals:**
- `is_descending` and `is_ascending` are the most direct features for classifying flight phase (climb / cruise / descent / emergency).
- `sensor_aircraft_dist_km` enables hotspot zone analysis — regions where many aircraft are detected far from sensors indicate high-traffic airspace with sparse ground coverage.
- `has_position` and `has_velocity` allow the model to distinguish message types without relying on `TypeCode` alone.

---

## 4. Encoding and Normalisation

### 4.1 Categorical encoding

| Column | Method | Result |
|--------|--------|--------|
| `sensorType` | One-hot encoding | 4 binary columns: `sensor_OpenSky`, `sensor_Radarcape`, `sensor_SBS-3`, `sensor_dump1090` |
| `SpeedType` | Binary encoding | 1 column: `SpeedType_is_GS` (1 = Ground Speed, 0 = True Air Speed or null) |

One-hot encoding was chosen for `sensorType` because it has only 4 distinct values and no ordinal relationship between them — label encoding would imply a false ordering. Binary encoding was used for `SpeedType` because it has only two meaningful values.

### 4.2 Null imputation

After dropping sparse columns and engineering derived features, the remaining numeric columns still contained nulls (for example, `Altitude_ft` is only populated for TypeCode 9–18 messages, `Speed_kt` only for TypeCode 19). All nulls were filled with the **column median** using scikit-learn `SimpleImputer`.

Median imputation was chosen over mean imputation because several columns (e.g. `sensorLatitude`, `Altitude_ft`) have skewed distributions or extreme outliers that would distort the mean.

### 4.3 Standardisation

All 25 numeric columns (after encoding and imputation) were standardised using scikit-learn `StandardScaler` (zero mean, unit variance). Standardisation is required before PCA because PCA is sensitive to feature scale — without it, high-magnitude columns such as `timestamp` (values ~1.48 × 10⁹) would dominate the principal components regardless of their actual informational content.

---

## 5. Dimensionality Reduction — PCA

### 5.1 Method

Principal Component Analysis (PCA) was applied using scikit-learn `PCA` with `random_state=42`. The input was the standardised 25-column feature matrix (621,440 × 25). PCA was run with `n_components=15` to inspect the explained variance curve and select an appropriate number of components.

### 5.2 Explained variance

| Component | Explained Variance | Cumulative Variance |
|-----------|-------------------|---------------------|
| PC1 | 10.93% | 10.93% |
| PC2 | 8.85% | 19.78% |
| PC3 | 8.45% | 28.23% |
| PC4 | 7.68% | 35.91% |
| PC5 | 6.61% | 42.52% |
| PC6 | 5.31% | 47.83% |
| PC7 | 5.02% | 52.85% |
| PC8 | 4.55% | 57.40% |
| PC9 | 4.30% | 61.71% |
| PC10 | 4.13% | 65.84% |
| PC11 | 4.01% | 69.85% |
| PC12 | 3.95% | 73.80% |
| PC13 | 3.87% | 77.68% |
| PC14 | 3.62% | 81.30% |
| PC15 | 3.36% | 84.66% |

The full explained variance table is saved at `data_examples/feature_engineering/pca_explained_variance.csv`.

### 5.3 Number of components chosen and interpretation

**15 components were retained**, explaining **84.66% of the total variance**.

The variance is spread relatively evenly across components (no single component dominates), which reflects the nature of the dataset — ADS-B messages contain several independent sources of variation: sensor location, signal strength, aircraft flight phase, message type, and timing. No sharp elbow is visible in the explained variance curve, which is characteristic of datasets where features represent genuinely different physical phenomena rather than correlated measurements of the same underlying variable.

84.66% retained variance is considered adequate for the project ML goals:
- **Clustering (Task 07):** 15 components provide sufficient structure to separate flight phases and geographic zones without the noise of 25 raw features.
- **Classification (Task 08):** The retained variance preserves the key discriminating features (`is_descending`, `VertRate_fpm`, `Altitude_ft`, sensor type) that distinguish normal landing from emergency descent.

Increasing to 19–20 components would reach ~90% variance but at the cost of additional dimensions with diminishing returns for clustering algorithms.

---

## 6. Output

### 6.1 Feature matrix

| Property | Value |
|---|---|
| File | `data_examples/feature_engineering/feature_matrix.parquet` |
| Format | Parquet (single file, Apache Arrow compatible) |
| Shape | 621,440 rows × 15 columns |
| Columns | PC1 through PC15 (PCA components) |
| Readable by | pandas, PySpark, DuckDB, any Arrow-compatible tool |

### 6.2 Supporting files

| File | Description |
|------|-------------|
| `data_examples/feature_engineering/feature_matrix_sample.csv` | First 5 rows of the feature matrix |
| `data_examples/feature_engineering/pca_explained_variance.csv` | Per-component explained and cumulative variance |

### 6.3 Sample (first 5 rows)

| PC1 | PC2 | PC3 | PC4 | PC5 |
|-----|-----|-----|-----|-----|
| −0.1735 | 0.5900 | 0.8699 | 0.0716 | −0.6260 |
| −0.0952 | −0.4277 | −1.7614 | −0.1535 | 0.0950 |
| −0.1057 | −1.1400 | −0.8215 | −0.0791 | 0.6887 |
| −0.0254 | −2.2720 | 0.0565 | −0.0106 | 1.7293 |
| 0.0819 | −1.4078 | −1.4440 | −0.1580 | 0.5931 |

*(Full sample with all 15 components in `feature_matrix_sample.csv`)*

---

## 7. How to Run

### 7.1 Prerequisites

| Requirement | Version |
|---|---|
| Python | 3.10 or later |
| Dependencies | `pip install -r requirements.txt` |

Key packages: `pandas`, `pyarrow`, `scikit-learn`, `numpy`.

The Task 04/05 pipeline must have been run first to produce `data_examples/big_data_processing/cleaned.parquet`. If the file is already present it can be used directly.

### 7.2 Input sample size

The cleaning pipeline (`scripts/data_processing/pipeline.py`) supports two sample sizes. Both work as input for the feature engineering pipeline — the larger sample produces a richer feature matrix.

| Sample | File | Size | Cleaned rows | Notes |
|--------|------|------|-------------|-------|
| 300k | `data_big_data_processing/source/sample_300000.avro` | 25 MB | ~196,000 | Committed to the repository |
| 1M | `data_big_data_processing/source/sample_1000000.avro` | 81 MB | ~621,000 | Excluded from git (too large); regenerate with the command below |

To regenerate the 1M sample from the full dataset:

```bash
# Requires the full Avro file at data/20170109_16_anonymized.avro
python scripts/data_processing/pipeline.py --sample 1000000 --skip-eda
```

The feature matrix committed to this repository was produced from the **1M sample** (621,440 cleaned rows), which provides approximately 3x more aircraft and flight pattern diversity than the 300k sample and improves the quality of downstream clustering and classification tasks. If the 1M sample is not available, the 300k sample can be used directly — only the `--sample` argument changes:

```bash
python scripts/data_processing/pipeline.py --sample 300000 --skip-eda
```

### 7.3 Run the feature engineering pipeline

```bash
# From the project root (s22734/)
python scripts/feature_engineering/pipeline.py
```

The script will:
1. Load `data_examples/big_data_processing/cleaned.parquet`
2. Drop low-signal columns
3. Engineer derived features (`has_position`, `has_velocity`, `is_descending`, `is_ascending`, `sensor_aircraft_dist_km`)
4. One-hot encode `sensorType`; binary encode `SpeedType`
5. Impute nulls with column medians
6. Standardise all numeric features with `StandardScaler`
7. Apply PCA with 15 components and print the explained variance table
8. Write `feature_matrix.parquet`, `feature_matrix_sample.csv`, and `pca_explained_variance.csv` to `data_examples/feature_engineering/`

---

## 8. Assumptions and Limitations

1. **Message-level granularity.** Each row in the feature matrix corresponds to one ADS-B message, not one aircraft. Columns such as `Altitude_ft` and `Speed_kt` are mutually exclusive per row because different TypeCodes carry different payloads. Median imputation fills the missing values, and the `has_position` / `has_velocity` flags preserve this information explicitly. Aircraft-level aggregation (grouping by ICAO) is deferred to Task 07 where it is more appropriate as a clustering pre-processing step.
2. **Aircraft coordinates are sparse.** `aircraft_lat` and `aircraft_lon` are populated for approximately 4.5% of rows — only TypeCode 9–18 messages where the receiving sensor also had known coordinates. The `has_position` binary flag and `sensor_aircraft_dist_km` (null-imputed to median) convert this sparsity into a usable signal rather than discarding it.
3. **PCA components are not directly interpretable.** The PC1–PC15 columns are linear combinations of all 25 original features. Direct human interpretation of individual component values is not meaningful; the components are designed for consumption by downstream ML algorithms, not for manual inspection.
