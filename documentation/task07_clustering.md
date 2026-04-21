# Task 07 — Clustering

## 1. Pipeline Overview

This task applies K-Means clustering to the feature matrix produced in Task 06. The pipeline selects the number of clusters using the elbow method, trains the final model, evaluates it with Silhouette Score and Davies-Bouldin Index, and saves cluster assignments with visualisations. The discovered clusters group ADS-B messages by flight phase and message type, providing a foundation for flight behaviour analysis in later tasks.

| Property | Value |
|---|---|
| Processing engine | Python — scikit-learn, pandas, matplotlib |
| Script | `scripts/clustering/pipeline.py` |
| Input | `data_examples/feature_engineering/feature_matrix.parquet` |
| Output | `data_examples/clustering/` |
| Input shape | 621,440 rows × 15 PCA components |
| Algorithm | K-Means (scikit-learn) |
| Clusters (k) | 3 |

---

## 2. Input Data

The input is the feature matrix produced by the Task 06 pipeline. It contains 621,440 rows (one per cleaned ADS-B message) and 15 columns (PC1–PC15 — the principal components produced by PCA). All values are standardised (zero mean, unit variance from Task 06 StandardScaler).

| Property | Value |
|---|---|
| File | `data_examples/feature_engineering/feature_matrix.parquet` |
| Shape | 621,440 × 15 |
| Columns | PC1 through PC15 |
| Origin | Task 06 feature engineering pipeline |

---

## 3. Algorithm Choice — K-Means

K-Means was chosen as the primary clustering algorithm for the following reasons:

- **Dataset size:** 621,440 rows is large enough that hierarchical clustering (AgglomerativeClustering) is computationally infeasible — it requires O(n²) memory and time. K-Means scales linearly with n and converges quickly on this dataset.
- **Feature space:** The input is a dense numeric matrix of PCA components — no categorical or mixed-type features — which is exactly the space K-Means is designed for.
- **Project goals:** K-Means is appropriate for identifying compact, well-separated groups such as flight phases (cruise, descent, velocity-only messages), which are the natural groupings in ADS-B data.
- **Framework:** scikit-learn `KMeans` was used instead of Spark MLlib because the dataset fits comfortably in memory on a single machine (621k rows × 15 float64 columns ≈ 70 MB). The choice is consistent with Task 06 which also used scikit-learn.

---

## 4. Choosing k — Elbow Method

### 4.1 Method

K-Means was fitted for k = 2 through 10. The Within-Cluster Sum of Squares (WCSS, also called inertia) was recorded for each k. WCSS measures the total squared distance of each point from its cluster centroid — lower is better, but decreasing k always reduces WCSS, so the goal is to find the "elbow" where additional clusters stop providing meaningful reduction.

### 4.2 WCSS results

| k | WCSS |
|---|------|
| 2 | 11,948,967 |
| 3 | 10,583,347 |
| 4 | 9,660,444 |
| 5 | 8,866,242 |
| 6 | 8,131,183 |
| 7 | 7,439,465 |
| 8 | 6,770,854 |
| 9 | 6,083,464 |
| 10 | 5,667,269 |

**Elbow curve:** `data_examples/clustering/elbow_curve.png`

### 4.3 Chosen k

**k = 3** was selected. The elbow detection algorithm identified k = 3 as the point of maximum curvature on the normalised WCSS curve — the sharpest relative reduction in WCSS occurs between k = 2 and k = 3 (drop of ~1.37M), after which each additional cluster yields diminishing returns. This is also consistent with the natural structure of the ADS-B data, which contains three dominant message categories: position messages from cruising aircraft, position messages from aircraft in a different geographic zone, and velocity-only messages.

---

## 5. Evaluation

Silhouette Score and Davies-Bouldin Index were computed on a random sample of 10,000 rows (full-dataset computation is O(n²) and not feasible on a single machine for 621k rows).

| Metric | Value | Interpretation |
|--------|-------|---------------|
| Silhouette Score | 0.2132 | Ranges from −1 to +1. A score of 0.21 indicates moderate cluster separation. This is expected for ADS-B data: the clusters represent message types and flight phases that exist on a continuum rather than as sharply separated groups — aircraft transition smoothly between phases, producing overlapping feature values near cluster boundaries. |
| Davies-Bouldin Index | 1.8824 | Lower is better (0 = perfect separation). A value of 1.88 is consistent with the moderate Silhouette Score and reflects the same overlap between clusters. |
| WCSS (inertia) | 10,583,347 | The total within-cluster variance for k = 3. Used in the elbow method; not directly comparable across datasets. |

The moderate scores are acceptable given the nature of the data. ADS-B messages do not form perfectly separated clusters because different message types (position, velocity, all-call) share several common features (sensor type, signal strength, timing). The clustering is still meaningful — each cluster has a clear dominant profile as described in Section 6.

---

## 6. Business Interpretation of Clusters

Cluster profiles were derived by computing the median of original (pre-PCA) features per cluster. The table below summarises the key distinguishing characteristics:

| | Cluster 0 | Cluster 1 | Cluster 2 |
|---|---|---|---|
| **Size** | 358,232 (57.6%) | 213,773 (34.4%) | 49,435 (8.0%) |
| **Median Altitude (ft)** | 35,950 | 34,525 | — (null) |
| **Median Speed (kt)** | 482 | — (null) | 427 |
| **Median VertRate (fpm)** | 0 | — (null) | 0 |
| **Dominant DF** | 11 | 11 | 17 |
| **Dominant TypeCode** | 11 (position) | 11 (position) | 19 (velocity) |
| **Aircraft lat/lon present** | Yes | Yes | No |
| **Sensor location** | ~50.2°N, 7.3°E (Central Europe) | ~48.2°N, 8.5°E (Switzerland) | ~48.2°N, 8.5°E (Switzerland) |

### Cluster 0 — Cruising aircraft, full data (Central Europe)
The largest cluster (57.6%) contains position messages from aircraft cruising at approximately 35,950 ft at 482 kt with zero vertical rate. Both aircraft position and sensor position are available. These are aircraft actively tracked by sensors in Central Europe (Germany/Netherlands area) with complete ADS-B telemetry. This cluster represents the core of the network's coverage — high-altitude commercial flights in cruise phase.

### Cluster 1 — Cruising aircraft, position only (Switzerland / Southern Europe)
The second cluster (34.4%) also contains high-altitude aircraft (34,525 ft median) but has no speed or vertical rate data. This indicates these rows are pure position messages (TypeCode 9–18) without a corresponding velocity message (TypeCode 19) in the same snapshot. Aircraft and sensor positions are present but concentrated further south (~48°N). This cluster represents aircraft that were detected positionally but whose velocity messages either arrived in a different time window or were not decoded.

### Cluster 2 — Velocity messages, no position (all sensors)
The smallest cluster (8.0%) contains velocity messages (TypeCode 19, DF=17 ADS-B). These rows have speed (427 kt median) and zero vertical rate but **no aircraft lat/lon** — velocity messages do not carry position data in the ADS-B protocol. This cluster cleanly separates the velocity message type from the position message types in Clusters 0 and 1.

### Summary
The three clusters correspond to the three dominant message categories in the ADS-B snapshot:
- **Cluster 0:** Full-telemetry position messages, Central Europe cruising aircraft
- **Cluster 1:** Position-only messages, Southern Europe / Switzerland cruising aircraft
- **Cluster 2:** Velocity-only messages, no position data

This cluster structure is directly useful for the project's ML goals: Cluster 2 can be filtered out when building flight trajectory models (no position available), while Clusters 0 and 1 provide the spatial data needed for hotspot zone analysis. Detecting landing or emergency descent would require enriching these clusters with a time dimension — grouping by ICAO over the full dataset to observe altitude trends per aircraft.

---

## 7. Output

### 7.1 Files

| File | Description | Shape |
|------|-------------|-------|
| `cluster_assignments.parquet` | Full feature matrix (PC1–PC15) with cluster label column | 621,440 × 16 |
| `cluster_assignments_sample.csv` | First 10 rows of cluster assignments | 10 × 16 |
| `cluster_profile.csv` | Mean of each PCA component per cluster | 3 × 16 |
| `cluster_raw_profile.csv` | Median of original features per cluster (used for business interpretation) | 3 × 11 |
| `elbow_curve.png` | WCSS vs k plot with chosen k marked | — |
| `cluster_scatter.png` | PC1 vs PC2 scatter plot coloured by cluster (sample of 20,000 rows) | — |

### 7.2 Schema of cluster_assignments.parquet

| Column | Type | Description |
|--------|------|-------------|
| PC1 – PC15 | float64 | PCA components from Task 06 |
| cluster | int32 | Cluster label (0, 1, or 2) |

### 7.3 Cluster distribution

| Cluster | Rows | Share |
|---------|------|-------|
| 0 | 358,232 | 57.6% |
| 1 | 213,773 | 34.4% |
| 2 | 49,435 | 8.0% |

---

## 8. How to Run

### 8.1 Prerequisites

| Requirement | Version |
|---|---|
| Python | 3.10 or later |
| Dependencies | `pip install -r requirements.txt` |

Key packages: `pandas`, `pyarrow`, `scikit-learn`, `numpy`, `matplotlib`.

The Task 06 feature engineering pipeline must have been run first to produce `data_examples/feature_engineering/feature_matrix.parquet`. If the file is already present it can be used directly.

### 8.2 Run the clustering pipeline

```bash
# From the project root (s22734/)
python scripts/clustering/pipeline.py
```

The script will:
1. Load `data_examples/feature_engineering/feature_matrix.parquet`
2. Run K-Means for k = 2 to 10 and record WCSS for each k
3. Detect the elbow and select k automatically
4. Save `elbow_curve.png` to `data_examples/clustering/`
5. Train the final K-Means model with the chosen k
6. Compute Silhouette Score and Davies-Bouldin Index on a 10,000-row sample
7. Save `cluster_scatter.png` to `data_examples/clustering/`
8. Write `cluster_assignments.parquet`, `cluster_assignments_sample.csv`, `cluster_profile.csv`, and `cluster_raw_profile.csv` to `data_examples/clustering/`

---

## 9. Assumptions and Limitations

1. **Message-level clustering.** Each row is one ADS-B message, not one aircraft. The clusters therefore represent message types and reception conditions, not individual aircraft behaviour. Aircraft-level analysis (e.g. grouping by ICAO to observe altitude trends over time) is deferred to the classification task and requires processing a longer time window of data.
2. **Silhouette Score computed on a sample.** Full-dataset Silhouette Score computation is O(n²) in both time and memory, making it infeasible for 621k rows on a single machine. The 10,000-row random sample is representative and sufficient for evaluation purposes.
3. **Elbow is not sharp.** The WCSS curve decreases smoothly without a pronounced elbow, which is characteristic of high-dimensional PCA-transformed data where variance is distributed across many components. The automatic elbow detection at k = 3 is consistent with the three natural message categories in the data.
4. **Local Spark mode not used.** scikit-learn was chosen over Spark MLlib because the 621k × 15 feature matrix fits in memory (~70 MB). Scaling to the full OpenSky dataset would require Spark MLlib's distributed KMeans implementation.
