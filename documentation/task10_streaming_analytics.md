# Task 10 — Streaming Analytics

## 1. Overview

This task extends the Kafka pipeline from Task 09 by adding real-time machine learning inference and windowed aggregation to the ADS-B message stream. A PySpark micro-batch job reads continuously from the `adsb-stream` Kafka topic, assigns each arriving message a cluster label using a pre-trained K-Means pipeline, computes 30-second tumbling-window aggregations using Spark SQL, and writes all results to a CSV file sink.

| Property | Value |
|---|---|
| Streaming framework | PySpark 4.1.1 (local mode) |
| Kafka consumer | `confluent-kafka` 2.14.0 |
| ML step | Option A — pre-trained scikit-learn pipeline (joblib) |
| ML model | K-Means k=3 (SimpleImputer → StandardScaler → KMeans) |
| Window type | Tumbling window, 30-second duration |
| Micro-batch duration | 10 seconds |
| Number of batches (demo run) | 5 (batches 0–4, ~50 s of live data) |
| Total messages processed | 5,000 |
| Output | `data_examples/streaming_analytics/` |
| Checkpoint | `data_examples/streaming_analytics/checkpoints/checkpoint.json` |

---

## 2. Architecture

```
cleaned.parquet
      |
      v
[ producer.py ]  --JSON-->  [ Kafka Broker ]   (Topic: adsb-stream)
                                   |
                                   v
                       [ spark_streaming.py ]
                          (micro-batch loop)
                               |
                  +------------+-------------+
                  |                          |
                  v                          v
       apply_model()                 compute_windows()
    (sklearn KMeans)              (Spark SQL tumbling window)
                  |                          |
                  v                          v
       batch_results/                 window_results/
       batch_NNNN.csv                 window_NNNN.csv
                  |                          |
                  +------------+-------------+
                               |
                    all_batches.csv   all_windows.csv
                    checkpoints/checkpoint.json
```

### How the components connect

1. **Task 09 Kafka producer** (`producer.py`) replays `cleaned.parquet` as a simulated live ADS-B feed at ~91 messages/second into the `adsb-stream` topic.
2. **`spark_streaming.py`** polls that topic using a `confluent-kafka` consumer in 10-second micro-batches, converts each batch to a pandas DataFrame, applies ML inference, feeds the result into PySpark for schema validation and Spark SQL windowed aggregation, and writes outputs to disk.
3. After all batches complete, the per-batch and per-window CSVs are merged into `all_batches.csv` and `all_windows.csv`.

### Why confluent-kafka instead of Spark's built-in Kafka connector

Spark's `spark-sql-kafka` connector requires Hadoop native libraries (`winutils.exe`) on Windows to initialise the SparkContext with JAR dependencies. Using `confluent-kafka` for message ingestion keeps Spark's role focused on analytics (schema enforcement, SQL windowing) without requiring any Hadoop installation.

---

## 3. Streaming job — `spark_streaming.py`

### 3.1 Entry point and configuration

```
ROOT/scripts/streaming/spark_streaming.py
```

Key constants:

| Constant | Value | Meaning |
|---|---|---|
| `MICRO_BATCH_SEC` | 10 | Seconds of Kafka messages per micro-batch |
| `WINDOW_DURATION` | 30 | Tumbling window size in seconds |
| `MAX_BATCHES` | 8 | Maximum batches before the job stops (0 = run forever) |
| `IDLE_TIMEOUT_SEC` | 20 | Stop early if no Kafka messages arrive for this many seconds |
| `KAFKA_BOOTSTRAP` | `localhost:9092` | Kafka broker address |
| `TOPIC` | `adsb-stream` | Kafka topic (from Task 09) |

### 3.2 Processing steps per micro-batch

1. **Poll Kafka** — `read_batch()` collects all messages arriving within `MICRO_BATCH_SEC` seconds.
2. **Type coercion** — `_coerce_schema()` converts all numeric columns to the correct types; non-numeric values (e.g. ICAO hex strings in sparse records) are coerced to `NaN`.
3. **ML inference** — `apply_model()` runs the pre-trained scikit-learn pipeline and appends a `cluster` column (0, 1, or 2) to every row.
4. **Save batch CSV** — the labelled batch is written to `batch_results/batch_NNNN.csv`.
5. **Spark SQL windowed aggregation** — `compute_windows()` loads the batch into a PySpark DataFrame (via a temp JSONL file for native JVM reading), applies a 30-second tumbling window, and returns the aggregated result.
6. **Save window CSV** — the window result is written to `window_results/window_NNNN.csv`.
7. **Checkpoint** — `write_checkpoint()` records the last processed batch ID and cumulative Kafka offset.

### 3.3 Spark schema

Each micro-batch is validated against the following schema before windowed aggregation:

```
sensorSerialNumber  LongType
sensorType          StringType
sensorLatitude      DoubleType
sensorLongitude     DoubleType
RSSIPacket          DoubleType
DF                  DoubleType
TypeCode            DoubleType
Altitude_ft         DoubleType
Speed_kt            DoubleType
VertRate_fpm        DoubleType
aircraft_lat        DoubleType
aircraft_lon        DoubleType
produce_timestamp   StringType
cluster             LongType
```

---

## 4. Machine learning on the stream

### 4.1 Approach — Option A (pre-trained model)

A scikit-learn inference pipeline is trained offline on the full cleaned dataset and saved to disk. The streaming job loads it once at startup and applies it to every arriving micro-batch. This is Option A from the task specification: applying a pre-trained model to the stream.

### 4.2 Why a dedicated stream model (not the Task 07 model directly)

The Task 07 clustering model uses PCA as a dimensionality-reduction step, which requires all 25 features to be present simultaneously. Sparse ADS-B streaming records frequently have `null` values for fields that depend on message type (e.g. `Altitude_ft` is only present in position messages, `Speed_kt` only in velocity messages). Passing a sparse row through PCA would either crash or produce meaningless components.

A dedicated stream model is therefore trained on the 8 features that are **reliably present or imputably recoverable** in every message, using the same K-Means k=3 configuration chosen by the elbow method in Task 07.

### 4.3 Training — `train_stream_model.py`

```
ROOT/scripts/streaming/train_stream_model.py
```

| Step | Detail |
|---|---|
| Input | `data_examples/big_data_processing/cleaned.parquet` (621,440 rows) |
| Features | `RSSIPacket`, `DF`, `TypeCode`, `Altitude_ft`, `Speed_kt`, `VertRate_fpm`, `sensorLatitude`, `sensorLongitude` |
| Pipeline | `SimpleImputer(strategy="median")` → `StandardScaler()` → `KMeans(k=3, n_init=10)` |
| Clusters | k=3 (matches Task 07 elbow method result) |
| Training distribution | {0: 557,570, 1: 53,194, 2: 10,676} |

### 4.4 Saved artefacts

| File | Contents |
|---|---|
| `streaming_analytics/stream_model.pkl` | Fitted scikit-learn Pipeline (joblib) |
| `streaming_analytics/stream_features.pkl` | Ordered list of 8 feature column names |
| `streaming_analytics/cluster_centroids.csv` | Cluster centroids in original feature space |

### 4.5 Cluster interpretation

| Cluster | Avg RSSI | Avg DF | Avg TypeCode | Avg Altitude (ft) | Avg Speed (kt) | Avg VertRate (fpm) | Geographic centre |
|---|---|---|---|---|---|---|---|
| 0 | 73.0 | 9.2 | 19.1 | 34,502 | 425 | +5 | 48.4°N, 8.6°E (Central Europe) |
| 1 | 76.3 | 17.0 | 10.3 | 30,175 | 427 | 0 | 48.3°N, 8.6°E (Central Europe) |
| 2 | 72.0 | 7.1 | 18.5 | 33,978 | 422 | +6 | 32.7°N, 93.9°W (North America) |

Cluster 0 and 1 capture the dominant European air traffic (differing primarily in Downlink Format — DF9 vs DF17); Cluster 2 groups a smaller subset of North American sensors receiving at different DF ranges.

### 4.6 ML output in the stream

The `cluster` column is appended to every row of each micro-batch and written to `batch_results/batch_NNNN.csv`. Example rows from `batch_results/batch_0000.csv`:

```
sensorSerialNumber,sensorType,sensorLatitude,sensorLongitude,RSSIPacket,DF,...,produce_timestamp,cluster
-630188062,dump1090,,,51.0,19.0,...,2026-05-13T22:03:23.454440+00:00,0
699700118,OpenSky,50.05,8.49,48.0,19.0,...,2026-05-13T22:03:23.465178+00:00,0
83817006,OpenSky,41.86,12.62,65.0,19.0,...,2026-05-13T22:03:23.475737+00:00,0
```

---

## 5. Windowed aggregation

### 5.1 Window type and parameters

| Property | Value |
|---|---|
| Window type | Tumbling (fixed, non-overlapping) |
| Window duration | 30 seconds |
| Slide | N/A (tumbling windows do not slide) |
| Group by | `(window_start, window_end, cluster)` |

### 5.2 Business justification

A 30-second tumbling window balances responsiveness with statistical stability for ADS-B monitoring:

- **Too short (< 10 s):** Individual windows contain too few messages to produce meaningful averages; cluster distributions become noisy.
- **Too long (> 60 s):** Latency becomes unacceptable for operational alerting — a sensor outage or sudden traffic anomaly could go undetected for over a minute.
- **30 seconds** produces windows that contain several hundred messages each (at ~91 messages/s ingestion rate), giving stable RSSI averages and reliable sensor counts while keeping detection latency operationally useful.

### 5.3 Metrics computed per window

| Column | Spark SQL expression | Business meaning |
|---|---|---|
| `message_count` | `count(*)` | Total ADS-B messages received in this window from this cluster |
| `avg_rssi` | `avg(RSSIPacket)` | Average signal strength — drop indicates sensor degradation |
| `unique_sensors` | `countDistinct(sensorSerialNumber)` | Number of distinct ground receivers active in this window |

### 5.4 Spark SQL implementation

```python
win_sdf = (
    sdf
    .groupBy(
        window(col("event_time"), "30 seconds"),
        col("cluster"),
    )
    .agg(
        count("*").alias("message_count"),
        avg("RSSIPacket").alias("avg_rssi"),
        countDistinct("sensorSerialNumber").alias("unique_sensors"),
    )
    .select(
        col("window.start").cast("string").alias("window_start"),
        col("window.end").cast("string").alias("window_end"),
        col("cluster"),
        col("message_count"),
        col("avg_rssi"),
        col("unique_sensors"),
        lit(batch_id).alias("batch_id"),
    )
    .orderBy("window_start", "cluster")
)
```

### 5.5 Windowed output sample

Full output: `data_examples/streaming_analytics/all_windows.csv` (17 rows across 3 windows).

| window_start | window_end | cluster | message_count | avg_rssi | unique_sensors | batch_id |
|---|---|---|---|---|---|---|
| 2026-05-14 00:03:00 | 2026-05-14 00:03:30 | 0 | 390 | 59.81 | 43 | 0 |
| 2026-05-14 00:03:00 | 2026-05-14 00:03:30 | 1 | 15 | 70.55 | 7 | 0 |
| 2026-05-14 00:03:00 | 2026-05-14 00:03:30 | 2 | 1 | 70.00 | 1 | 0 |
| 2026-05-14 00:03:30 | 2026-05-14 00:04:00 | 0 | 1,339 | 70.95 | 69 | 1 |
| 2026-05-14 00:03:30 | 2026-05-14 00:04:00 | 1 | 103 | 73.21 | 38 | 1 |
| 2026-05-14 00:03:30 | 2026-05-14 00:04:00 | 2 | 23 | 19.26 | 3 | 2 |
| 2026-05-14 00:04:00 | 2026-05-14 00:04:30 | 0 | 843 | 82.80 | 44 | 4 |
| 2026-05-14 00:04:00 | 2026-05-14 00:04:30 | 1 | 128 | 81.00 | 32 | 4 |

**Observations:**
- Cluster 0 dominates every window, consistent with the training distribution (88% of training records).
- The `avg_rssi` for Cluster 2 drops to 19.3 dBm in the 00:03:30 window, significantly below the 72 dBm centroid — this window captured messages from sensors operating at the edge of reception range.
- `unique_sensors` peaks at 69 in the 00:03:30 window, reflecting the highest message density batch (1,637 messages in batch 1).

---

## 6. Checkpointing

### 6.1 Configuration

The streaming job writes a JSON checkpoint file after every successfully processed micro-batch:

```
data_examples/streaming_analytics/checkpoints/checkpoint.json
```

Contents after the demo run:

```json
{
  "batch_id": 4,
  "kafka_offset": 5000,
  "timestamp": "2026-05-13T22:04:19.158240+00:00"
}
```

### 6.2 Why checkpointing matters in production

In a production streaming job, the checkpoint serves two purposes:

1. **Exactly-once delivery:** If the job crashes mid-run, restarting from the checkpoint ensures that already-processed offsets are not reprocessed and that partially written output is not duplicated. Without a checkpoint, a restart would either replay all messages from the beginning (double-counting) or skip messages consumed before the crash (data loss).

2. **Offset management:** The checkpoint records the last Kafka offset confirmed as fully processed. Combined with `enable.auto.commit: True` on the consumer, this gives the operator a persistent audit trail of pipeline progress that survives process restarts.

### 6.3 Note on Windows compatibility

Spark Structured Streaming's native `checkpointLocation` option and `spark.sparkContext.setCheckpointDir()` both invoke Hadoop filesystem operations that require `winutils.exe` on Windows. Since this project runs on Windows without a Hadoop installation, the equivalent functionality is implemented via `write_checkpoint()`, which writes the same metadata (batch ID, offset, timestamp) to a JSON file. In a Linux or cloud deployment, `checkpointLocation` would be set directly on the `writeStream` or `setCheckpointDir` would point to HDFS or object storage.

---

## 7. Output files

All output is written to `data_examples/streaming_analytics/`:

| Path | Format | Rows | Description |
|---|---|---|---|
| `batch_results/batch_0000.csv` | CSV | 406 | Batch 0 — cluster-labelled messages |
| `batch_results/batch_0001.csv` | CSV | 1,637 | Batch 1 |
| `batch_results/batch_0002.csv` | CSV | 998 | Batch 2 |
| `batch_results/batch_0003.csv` | CSV | 988 | Batch 3 |
| `batch_results/batch_0004.csv` | CSV | 971 | Batch 4 |
| `all_batches.csv` | CSV | 5,000 | All batches merged |
| `window_results/window_0000.csv` | CSV | 3 | Windows from batch 0 |
| `window_results/window_0001.csv` | CSV | 4 | Windows from batch 1 |
| `window_results/window_0002.csv` | CSV | 3 | Windows from batch 2 |
| `window_results/window_0003.csv` | CSV | 5 | Windows from batch 3 |
| `window_results/window_0004.csv` | CSV | 2 | Windows from batch 4 |
| `all_windows.csv` | CSV | 17 | All windows merged |
| `checkpoints/checkpoint.json` | JSON | — | Last processed batch and offset |
| `stream_model.pkl` | joblib | — | Fitted sklearn Pipeline |
| `stream_features.pkl` | joblib | — | Feature column list |
| `cluster_centroids.csv` | CSV | 3 | Cluster centroids |

---

## 8. How to run the full pipeline

### Prerequisites

```
pip install pyspark confluent-kafka pandas pyarrow joblib scikit-learn
docker compose up -d          # start Kafka (apache/kafka:3.7.1, KRaft mode)
```

Train the stream model once (only needed if `stream_model.pkl` does not exist):

```
python scripts/streaming/train_stream_model.py
```

### Step 1 — Start the streaming job first

```
python scripts/streaming/spark_streaming.py
```

Wait until the console prints:

```
[streaming] Subscribed to topic: adsb-stream
```

> **Important:** the consumer uses `auto.offset.reset = latest`. Starting it before the producer ensures that all messages are captured from the moment they are produced. If the producer runs first, all messages land in the Kafka log before the consumer subscribes and are skipped.

### Step 2 — Start the producer in a second terminal

```
python scripts/streaming/producer.py
```

The producer sends 5,000 messages at ~91 messages/second (~55 seconds total). The streaming job processes them across 5 micro-batches of 10 seconds each, then exits on idle timeout.

### Step 3 — Verify output

```
data_examples/streaming_analytics/
  all_batches.csv          # 5,000 rows — every message with its cluster label
  all_windows.csv          # 17 rows — per-window aggregations
  batch_results/           # 5 per-batch CSVs
  window_results/          # 5 per-window CSVs
  checkpoints/checkpoint.json
```

### Expected console output

```
[streaming] --- Batch 0 (reading 10s of messages) ---
[streaming] Received 406 messages
[streaming] Cluster distribution: {0: 390, 1: 15, 2: 1}
[streaming] Windows: 3 rows | avg RSSI: 66.8

[streaming] --- Batch 1 (reading 10s of messages) ---
[streaming] Received 1637 messages
[streaming] Cluster distribution: {0: 1514, 1: 123}
[streaming] Windows: 4 rows | avg RSSI: 66.7
...
[streaming] Merging output files...
            all_batches.csv  -> 5,000 rows
            all_windows.csv  -> 17 rows
[streaming] Done.
```

---

## 9. Relation to business goals

The streaming analytics layer directly serves two of the project's core research questions:

**Sensor network reliability:** The `unique_sensors` and `avg_rssi` metrics computed per window give a near-real-time view of sensor health. A sudden drop in `unique_sensors` for a window flags a potential outage; a drop in `avg_rssi` below the cluster centroid value indicates degraded signal conditions at active receivers.

**Anomalous flight behaviour:** The cluster label assigned to each message in the stream identifies messages whose combination of signal strength, message type, altitude, and speed deviates from the dominant traffic pattern. Cluster 2 (North American sensor geometry at European traffic volumes) is the natural starting point for anomaly investigation — it represents the smallest, most distinctive group in the stream.

A production deployment would route Cluster 2 messages and any window whose `avg_rssi` falls more than two standard deviations below the centroid to an alerting system, enabling operators to respond within the 30-second window latency.
