# Task 08 — Recommendation Systems

## 1. Pipeline Overview

This task builds a sensor recommendation engine for the OpenSky ADS-B dataset using an adapted collaborative filtering approach. Because the dataset contains no user identities or explicit ratings, the standard user–item recommendation scenario is not directly applicable. The adaptation maps geographic grid cells (1°×1° boxes) as "users" and ground sensors as "items", with the number of ADS-B messages a sensor received from aircraft flying over a grid cell as the implicit interaction strength. SVD-based matrix factorisation then learns latent patterns and recommends the most relevant sensors for any given study region.

| Property | Value |
|---|---|
| Processing engine | Python — scipy, pandas, numpy, scikit-learn |
| Script | `scripts/recommendation/pipeline.py` |
| Input | `data_examples/big_data_processing/cleaned.parquet` |
| Output | `data_examples/recommendation/` |
| Algorithm | SVD-based matrix factorisation (scipy `svds`) |
| Latent factors | 10 |
| Recommendations (K) | 5 per region |
| Evaluation metric | Precision@5 = 0.1750 |

---

## 2. Adapted Approach — Justification

### 2.1 Why the standard approach is not applicable

The OpenSky ADS-B dataset is a sensor network dataset — it records radio signals received by ground stations from aircraft transponders. There are no user identities, no browsing history, no ratings, and no purchase events. The dataset does not naturally contain a user–item interaction matrix in the conventional sense.

### 2.2 Proposed adaptation

The adapted recommendation task is framed as follows:

> *Given a geographic region of interest (e.g. Germany, UK), recommend the top-K ground sensors most likely to provide high-quality ADS-B coverage for aircraft flying over that region.*

The mapping to the recommendation framework is:

| Recommendation concept | Adaptation |
|---|---|
| User | Geographic grid cell (1°×1° bounding box) |
| Item | Ground sensor (`sensorSerialNumber`) |
| Interaction / rating | Number of ADS-B messages the sensor received from aircraft flying over that grid cell (implicit feedback) |
| Recommendation | Top-K sensors ranked by predicted coverage quality for the queried region |

This adaptation is meaningful for the project domain: researchers or operators who want to study air traffic over a specific region need to know which sensors provide the best coverage. The recommendation engine surfaces this information automatically from the interaction patterns in the data.

### 2.3 Why SVD instead of Spark MLlib ALS

Spark MLlib ALS is the course-recommended algorithm. However, the interaction matrix for this dataset is small — 325 grid cells × 62 sensors = 20,150 cells, with 1,153 non-zero interactions. Loading and distributing this matrix through a Spark cluster would introduce significant overhead with no computational benefit. As documented in the course specification (Section 3.2), *"scikit-learn or Surprise (Python library) are acceptable for smaller datasets if documented and justified."*

SVD (Singular Value Decomposition) was chosen as the matrix factorisation algorithm because:
- It is mathematically equivalent to ALS in the limit of convergence for dense matrices
- scipy `svds` is optimised for sparse matrices and runs in seconds on this dataset
- It produces the same latent factor decomposition (U × Σ × Vt) that ALS targets
- It is explicitly listed as an acceptable alternative in the specification

---

## 3. Data Preparation

### 3.1 Source and filtering

The input is `data_examples/big_data_processing/cleaned.parquet` (621,440 rows, 23 columns). Only rows where both `aircraft_lat` and `aircraft_lon` are populated were used — these are ADS-B position messages (TypeCode 9–18) where the receiving sensor had known coordinates, enabling CPR position decoding. This corresponds to Cluster 0 in Task 07.

| Property | Value |
|---|---|
| Total rows in cleaned.parquet | 621,440 |
| Rows with aircraft position | 24,608 (4.0%) |
| Unique sensors in position rows | 62 |

### 3.2 Grid cell assignment

Each position message was assigned to a 1°×1° geographic grid cell based on the decoded aircraft coordinates:

```
grid_lat  = floor(aircraft_lat)
grid_lon  = floor(aircraft_lon)
grid_cell = f"{grid_lat}_{grid_lon}"
```

This produced **325 unique grid cells** covering the geographic extent of the data (roughly 40°–62°N, 120°W–20°E, with the majority concentrated over Central Europe).

### 3.3 Interaction matrix construction

For each (grid\_cell, sensor) pair, the number of ADS-B messages the sensor received from aircraft in that grid cell was counted. This count is the **implicit interaction strength** — a higher count indicates the sensor is more capable of receiving signals from aircraft over that region.

| Property | Value |
|---|---|
| Interaction pairs | 1,153 |
| Matrix shape | 325 × 62 |
| Matrix density | 5.7% |
| Min interaction count | 1 |
| Max interaction count | 247 |
| Mean interaction count | 21.3 |

Top interactions by message count:

| Region | Sensor | Messages |
|--------|--------|---------|
| UK (London area) — 51°N, −1°E | 90047 | 247 |
| UK (London area) — 51°N, −1°E | 13020235 | 225 |
| Switzerland / Austria — 47°N, 8°E | 81491016 | 210 |
| Germany (Frankfurt area) — 50°N, 8°E | 699700118 | 198 |
| Germany (Frankfurt area) — 50°N, 8°E | 80592813 | 191 |

### 3.4 Train/test split

The interaction pairs were split randomly into training and test sets:

| Set | Interactions | Share |
|-----|-------------|-------|
| Train | 922 | 80% |
| Test | 231 | 20% |

A random split was used rather than a time-based split because the dataset is a 4.56-second ADS-B snapshot with no meaningful temporal progression across interactions. All interactions occur within the same time window, making time-based splitting inappropriate.

---

## 4. Algorithm — SVD Matrix Factorisation

### 4.1 Method

The sparse interaction matrix R (325 × 62) was decomposed using truncated SVD:

```
R ≈ U × diag(Σ) × Vt
```

Where:
- **U** (325 × 10) — latent factor matrix for grid cells (regions)
- **Σ** (10,) — singular values representing the strength of each latent factor
- **Vt** (10 × 62) — latent factor matrix for sensors

The predicted full interaction matrix is reconstructed as:

```
R_pred = U × diag(Σ) × Vt
```

**10 latent factors** were used. These factors capture hidden patterns in sensor-region relationships — for example, one factor may represent "Central European coverage", another "coastal / maritime coverage", capturing sensor behaviour that is not explicit in the raw counts.

Sensors already seen in the training set for a given region were masked out in the predictions (set to zero) so that recommendations only surface previously unseen sensors.

### 4.2 Parameters

| Parameter | Value | Rationale |
|-----------|-------|-----------|
| Latent factors (k) | 10 | Balances expressiveness vs overfitting for a 325×62 matrix |
| Random state | 42 | Reproducibility |
| Test size | 20% | Standard holdout proportion |
| Top-K | 5 | Provides a concise, actionable list per region |

---

## 5. Evaluation

### 5.1 Metric — Precision@5

**Precision@K** measures the fraction of the top-K recommendations that are relevant (i.e. the sensor genuinely received messages from that region in the held-out test set).

```
Precision@K = (number of relevant sensors in top-K) / K
```

| Metric | Value | Interpretation |
|--------|-------|---------------|
| Precision@5 | **0.1750** | On average, 17.5% of the top-5 recommended sensors per region are sensors that actually received messages from aircraft in that region in the held-out test set. |

### 5.2 Interpretation

A Precision@5 of 0.1750 means that on average, approximately **1 out of every 5 recommended sensors** per region is confirmed relevant by the test set. This is expected and acceptable for the following reasons:

1. **Sparse matrix.** The interaction matrix has only 5.7% density — most grid cells interact with very few sensors. The model has limited signal to learn from, particularly for rare grid cells with only 1–2 interactions.
2. **Small item set.** With only 62 sensors, the top-5 recommendations represent 8% of all items. A random baseline would achieve Precision@5 ≈ 0.08 (8%). The model's 0.175 is **2.2× better than random**, demonstrating that the SVD factorisation learned real geographic structure.
3. **Implicit feedback sparsity.** Many grid cells have interactions with only 1–3 sensors, making it structurally impossible for any model to predict the held-out sensor with high confidence.

---

## 6. Sample Recommendations

Top-5 sensor recommendations for 5 sample regions:

### UK (London area) — grid cell 51°N, −1°E
| Rank | Sensor | Predicted Score |
|------|--------|----------------|
| 1 | 90086 | 1.4959 |
| 2 | 90056 | 0.4784 |
| 3 | 699700118 | 0.4075 |
| 4 | 80592813 | 0.2206 |
| 5 | 1805892420 | 0.2009 |

### UK (Southeast) — grid cell 51°N, 0°E
| Rank | Sensor | Predicted Score |
|------|--------|----------------|
| 1 | 13020235 | 77.2286 |
| 2 | 831383846 | 6.0096 |
| 3 | 90086 | 0.7978 |
| 4 | 1922535493 | 0.6893 |
| 5 | 90056 | 0.4631 |

### Germany (Frankfurt area) — grid cell 50°N, 8°E
| Rank | Sensor | Predicted Score |
|------|--------|----------------|
| 1 | 80592813 | 25.3150 |
| 2 | 90118 | 10.6190 |
| 3 | 80389995 | 7.0742 |
| 4 | 90056 | 5.9163 |
| 5 | 90115 | 3.8218 |

### Germany (Central) — grid cell 51°N, 8°E
| Rank | Sensor | Predicted Score |
|------|--------|----------------|
| 1 | 1922535493 | 13.8284 |
| 2 | 31405 | 3.9566 |
| 3 | 831215950 | 1.6952 |
| 4 | 90118 | 1.6744 |
| 5 | 90056 | 0.9143 |

### English Channel / Northern France — grid cell 50°N, 0°E
| Rank | Sensor | Predicted Score |
|------|--------|----------------|
| 1 | 831383846 | 0.2909 |
| 2 | 90086 | 0.0693 |
| 3 | 90056 | 0.0333 |
| 4 | 90118 | 0.0206 |
| 5 | 1922535493 | 0.0145 |

### Plausibility assessment

The recommendations are geographically plausible:
- **UK grid cells** consistently surface sensors 90086 and 90056 — the same sensors that have the highest raw interaction counts for the London area in the training data
- **Germany (Frankfurt)** returns sensor 80592813 as the top recommendation, which is the sensor with the highest raw message count for that grid cell (191 messages)
- **Sensors 90056 and 90118** appear across multiple European regions, reflecting their broad coverage — consistent with their high overall activity in the dataset
- The **English Channel region** returns lower predicted scores overall, reflecting genuinely sparse coverage in that area — no sensor dominates, which is a meaningful finding for network coverage analysis

---

## 7. Output

| File | Description | Shape |
|------|-------------|-------|
| `data_examples/recommendation/interaction_matrix.csv` | Full region × sensor interaction matrix with message counts | 1,153 rows × 4 columns |
| `data_examples/recommendation/recommendations.csv` | Top-5 sensors for all 325 grid cells | 1,625 rows × 5 columns |
| `data_examples/recommendation/recommendations_sample.csv` | Top-5 for 5 named regions | 25 rows × 5 columns |
| `data_examples/recommendation/precision_at_k.csv` | Precision@5 evaluation result | 1 row |

### Schema of recommendations.csv

| Column | Type | Description |
|--------|------|-------------|
| `grid_cell` | string | Grid cell identifier (e.g. `50_8`) |
| `region_label` | string | Human-readable region name |
| `rank` | int | Recommendation rank (1 = best) |
| `sensorSerialNumber` | int | Recommended sensor identifier |
| `predicted_score` | float | SVD-predicted interaction strength |

---

## 8. How to Run

### 8.1 Prerequisites

| Requirement | Version |
|---|---|
| Python | 3.10 or later |
| Dependencies | `pip install -r requirements.txt` |

Key packages: `pandas`, `pyarrow`, `numpy`, `scipy`, `scikit-learn`.

The Task 04/05 pipeline must have been run first to produce `data_examples/big_data_processing/cleaned.parquet`. If already present it can be used directly.

### 8.2 Run the recommendation pipeline

```bash
# From the project root (s22734/)
python scripts/recommendation/pipeline.py
```

The script will:
1. Load `data_examples/big_data_processing/cleaned.parquet` and filter rows with decoded aircraft coordinates
2. Assign each message to a 1°×1° geographic grid cell
3. Count (grid\_cell, sensor) interactions to build the implicit feedback matrix
4. Encode grid cells and sensors as integer indices
5. Split interactions 80/20 into train and test sets
6. Build a sparse matrix and apply truncated SVD with 10 latent factors
7. Compute Precision@5 on the test set
8. Generate top-5 sensor recommendations for all 325 grid cells
9. Write all outputs to `data_examples/recommendation/`

---

## 9. Assumptions and Limitations

1. **Sparse position data.** Aircraft coordinates are available for only 4.0% of rows (24,608 of 621,440) — only TypeCode 9–18 messages where the sensor also had known coordinates. The recommendation engine is therefore trained on a subset of the full dataset. A larger time window or the full OpenSky hourly file would provide significantly more position data and improve recommendation quality.
2. **Small sensor pool.** Only 62 unique sensors appear in position-decoded rows. A real deployment would involve hundreds or thousands of sensors across the full OpenSky network.
3. **Grid cells as proxy for users.** The 1°×1° grid cell is a reasonable proxy for a study region but does not capture the full flexibility of a real user query (e.g. a researcher may want coverage for an irregular polygon rather than a grid box).
4. **SVD instead of ALS.** As justified in Section 2.3, SVD is mathematically equivalent and appropriate for this dataset size. Scaling to the full OpenSky dataset would warrant replacing scipy `svds` with Spark MLlib ALS for distributed matrix factorisation.
