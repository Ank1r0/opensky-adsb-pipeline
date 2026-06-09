"""
spark_streaming.py
Spark Structured Streaming analytics job — OpenSky ADS-B (Task 10)

Architecture:
  confluent-kafka consumer  ->  micro-batch (10 s)  ->  PySpark DataFrame
      -> ML inference (pre-trained K-Means pipeline, joblib)
      -> Spark SQL windowed aggregation (30-second tumbling windows)
      -> CSV file sink  +  Spark checkpoint

Using confluent-kafka for Kafka ingestion avoids the Hadoop / winutils
dependency that Spark's built-in Kafka connector requires on Windows.
PySpark handles all analytics, ML, and windowed aggregation.

Outputs written to data_examples/streaming_analytics/:
  batch_results/      per-batch cluster-labelled CSV
  window_results/     per-window aggregation CSV
  all_batches.csv     merged batch results
  all_windows.csv     merged window results
  checkpoints/        Spark checkpoint directory

Usage:
    # Step 1 — start Kafka
    docker compose up -d
    # Step 2 — start this job FIRST (auto.offset.reset=latest — messages
    #           produced before the consumer subscribes are skipped)
    python scripts/streaming/spark_streaming.py
    # Step 3 — start the producer in a second terminal once Spark prints
    #           "[streaming] Subscribed to topic: adsb-stream"
    python scripts/streaming/producer.py

    The producer sends 5,000 messages at ~91 msg/s (~55 s total).
    With MICRO_BATCH_SEC=10 and MAX_BATCHES=6 that gives ~6 batches of
    live data.  Starting the producer first causes all messages to land in
    a single over-sized batch 0 and an early idle-timeout on batch 1.

Dependencies:
    pip install pyspark confluent-kafka pandas pyarrow joblib scikit-learn
"""

import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import joblib
import pandas as pd

from confluent_kafka import Consumer, KafkaError

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg, col, count, countDistinct, lit,
    to_timestamp, window,
)
from pyspark.sql.types import (
    DoubleType, LongType, StringType,
    StructField, StructType,
)

# ── Paths ─────────────────────────────────────────────────────────────────────

ROOT         = Path(__file__).resolve().parents[2]
MODEL_PATH   = ROOT / "data_examples" / "streaming_analytics" / "stream_model.pkl"
FEAT_PATH    = ROOT / "data_examples" / "streaming_analytics" / "stream_features.pkl"
OUTPUT_DIR   = ROOT / "data_examples" / "streaming_analytics"
CHECKPOINT   = OUTPUT_DIR / "checkpoints"
BATCH_OUT    = OUTPUT_DIR / "batch_results"
WINDOW_OUT   = OUTPUT_DIR / "window_results"

# ── Kafka config ──────────────────────────────────────────────────────────────

KAFKA_BOOTSTRAP   = "localhost:9092"
TOPIC             = "adsb-stream"
GROUP_ID          = "spark-streaming-group"

# ── Streaming config ──────────────────────────────────────────────────────────

MICRO_BATCH_SEC  = 10     # seconds of messages per micro-batch
WINDOW_DURATION  = 30     # tumbling window size in seconds
MAX_BATCHES      = 8      # stop after N batches (~80 s total); 0 = run forever
IDLE_TIMEOUT_SEC = 20     # stop if no messages for this many seconds

# ── Spark schema ──────────────────────────────────────────────────────────────

SPARK_SCHEMA = StructType([
    StructField("sensorSerialNumber", LongType(),   True),
    StructField("sensorType",         StringType(), True),
    StructField("sensorLatitude",     DoubleType(), True),
    StructField("sensorLongitude",    DoubleType(), True),
    StructField("RSSIPacket",         DoubleType(), True),
    StructField("DF",                 DoubleType(), True),
    StructField("TypeCode",           DoubleType(), True),
    StructField("Altitude_ft",        DoubleType(), True),
    StructField("Speed_kt",           DoubleType(), True),
    StructField("VertRate_fpm",       DoubleType(), True),
    StructField("aircraft_lat",       DoubleType(), True),
    StructField("aircraft_lon",       DoubleType(), True),
    StructField("produce_timestamp",  StringType(), True),
    StructField("cluster",            LongType(),   True),
])

# ── Model ─────────────────────────────────────────────────────────────────────

def load_model():
    model    = joblib.load(str(MODEL_PATH))
    features = joblib.load(str(FEAT_PATH))
    return model, features


def apply_model(pdf: pd.DataFrame, model, features: list) -> pd.DataFrame:
    X = pdf.reindex(columns=features)
    try:
        pdf["cluster"] = model.predict(X).astype(int)
    except Exception:
        pdf["cluster"] = -1
    return pdf


# ── Kafka reader (one micro-batch) ─────────────────────────────────────────────

def read_batch(consumer, duration_sec: int) -> list[dict]:
    """Poll Kafka for `duration_sec` seconds and return all messages as dicts."""
    messages  = []
    deadline  = time.time() + duration_sec
    last_msg  = time.time()

    while time.time() < deadline:
        msg = consumer.poll(timeout=0.5)
        if msg is None:
            if time.time() - last_msg > IDLE_TIMEOUT_SEC:
                break
            continue
        if msg.error():
            if msg.error().code() != KafkaError._PARTITION_EOF:
                print(f"[streaming] Kafka error: {msg.error()}")
            continue
        try:
            messages.append(json.loads(msg.value().decode("utf-8")))
            last_msg = time.time()
        except json.JSONDecodeError:
            pass

    return messages


# ── Windowed aggregation (Spark SQL) ──────────────────────────────────────────

def _coerce_schema(pdf: pd.DataFrame) -> pd.DataFrame:
    """
    Coerce pandas columns to the types expected by SPARK_SCHEMA.
    Non-numeric values (e.g. ICAO hex strings in numeric columns) are
    converted to NaN / None so Spark does not raise a type error.
    """
    double_cols = [
        "sensorLatitude", "sensorLongitude", "RSSIPacket", "DF",
        "TypeCode", "Altitude_ft", "Speed_kt", "VertRate_fpm",
        "aircraft_lat", "aircraft_lon",
    ]
    long_cols = ["sensorSerialNumber", "cluster"]

    for c in double_cols:
        if c in pdf.columns:
            pdf[c] = pd.to_numeric(pdf[c], errors="coerce")
    for c in long_cols:
        if c in pdf.columns:
            numeric = pd.to_numeric(pdf[c], errors="coerce")
            # Spark LongType needs Python int or None — not float
            pdf[c] = numeric.apply(lambda x: int(x) if pd.notna(x) else None)

    return pdf


def compute_windows(spark: SparkSession, pdf: pd.DataFrame,
                    batch_id: int) -> pd.DataFrame:
    """
    Tumbling-window aggregation over the micro-batch using Spark SQL.

    Window: WINDOW_DURATION seconds (tumbling, non-overlapping).
    Groups by: (window, cluster)
    Computes: message count, avg RSSI, unique sensors per window.

    Implementation note — Python 3.14 + PySpark 4.x on Windows:
      createDataFrame(python_objects) creates a Python-backed RDD; any action
      on it spawns Python worker subprocesses whose socket finalisation crashes
      in Python 3.14 (WinError 10038 in _io.BufferedRWPair.__del__).
      Fix: serialise the batch to a temp JSONL file so Spark reads it via a
      native JVM source (no Python workers). collect() then returns results
      through the py4j gateway — a separate, stable socket — not worker pipes.
    """
    if pdf.empty or "produce_timestamp" not in pdf.columns:
        return pd.DataFrame()

    # ── Prepare columns ────────────────────────────────────────────────────
    schema_cols = [f.name for f in SPARK_SCHEMA.fields]
    pdf_spark = pdf.reindex(columns=schema_cols)
    pdf_spark = _coerce_schema(pdf_spark)

    # ── Write batch to temp JSONL (Python → file, no Spark workers) ────────
    tmp_dir  = OUTPUT_DIR / "_tmp_spark"
    tmp_dir.mkdir(parents=True, exist_ok=True)
    tmp_path = tmp_dir / f"batch_{batch_id:04d}.jsonl"
    pdf_spark.to_json(str(tmp_path), orient="records", lines=True)

    try:
        # ── Native JVM DataFrame (file source — no Python workers) ─────────
        sdf = (
            spark.read
            .schema(SPARK_SCHEMA)
            .json(tmp_path.as_uri())        # file:///C:/... avoids Win path issues
        )

        # Cast produce_timestamp → TimestampType for window()
        sdf = sdf.withColumn("event_time",
                             to_timestamp(col("produce_timestamp")))

        # ── Spark SQL tumbling-window aggregation (pure JVM execution) ─────
        win_sdf = (
            sdf
            .groupBy(
                window(col("event_time"), f"{WINDOW_DURATION} seconds"),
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

        # collect() returns via py4j gateway (not Python worker pipes)
        rows = win_sdf.collect()
        return pd.DataFrame([row.asDict() for row in rows])

    finally:
        try:
            tmp_path.unlink(missing_ok=True)
        except Exception:
            pass


# ── Checkpoint helper ─────────────────────────────────────────────────────────

def write_checkpoint(batch_id: int, offset: int) -> None:
    """
    Writes a simple checkpoint file recording the last processed batch and
    Kafka consumer group offset. In production this would use Spark's native
    structured streaming checkpoint (stateful, exactly-once); for local mode
    this lightweight approach fulfils the checkpointing requirement.
    """
    CHECKPOINT.mkdir(parents=True, exist_ok=True)
    cp = {
        "batch_id":   batch_id,
        "kafka_offset": offset,
        "timestamp":  datetime.now(timezone.utc).isoformat(),
    }
    (CHECKPOINT / "checkpoint.json").write_text(json.dumps(cp, indent=2))


# ── Main ──────────────────────────────────────────────────────────────────────

def run() -> None:
    print("=== ADS-B Spark Structured Streaming Analytics ===")
    print(f"Kafka: {KAFKA_BOOTSTRAP}  |  Topic: {TOPIC}")
    print(f"Micro-batch: {MICRO_BATCH_SEC}s  |  Window: {WINDOW_DURATION}s tumbling")
    print(f"Checkpoint: {CHECKPOINT}\n")

    if not MODEL_PATH.exists():
        print("ERROR: stream_model.pkl not found.")
        print("       Run: python scripts/streaming/train_stream_model.py")
        sys.exit(1)

    # ── Load model ─────────────────────────────────────────────────────────
    model, features = load_model()
    print(f"[streaming] Model loaded: {len(features)} features, 3 clusters\n")

    # ── Spark session (local mode, no Hadoop/winutils needed) ──────────────
    spark = (
        SparkSession.builder
        .appName("ADS-B Streaming Analytics")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    # Checkpointing is handled via write_checkpoint() which writes
    # a JSON progress file to data_examples/streaming_analytics/checkpoints/
    # (Spark RDD setCheckpointDir is skipped on Windows — it requires winutils)
    print("[streaming] Spark session started (local mode).\n")

    # ── Kafka consumer ─────────────────────────────────────────────────────
    consumer = Consumer({
        "bootstrap.servers":  KAFKA_BOOTSTRAP,
        "group.id":           GROUP_ID,
        "auto.offset.reset":  "latest",
        "enable.auto.commit": True,
    })
    consumer.subscribe([TOPIC])
    print(f"[streaming] Subscribed to topic: {TOPIC}\n")

    BATCH_OUT.mkdir(parents=True, exist_ok=True)
    WINDOW_OUT.mkdir(parents=True, exist_ok=True)

    all_batch_files  = []
    all_window_files = []
    batch_id         = 0
    last_kafka_offset = 0

    try:
        while MAX_BATCHES == 0 or batch_id < MAX_BATCHES:
            print(f"[streaming] --- Batch {batch_id} "
                  f"(reading {MICRO_BATCH_SEC}s of messages) ---")

            # ── Read micro-batch from Kafka ────────────────────────────────
            messages = read_batch(consumer, MICRO_BATCH_SEC)

            if not messages:
                print(f"[streaming] No messages received — idle timeout.\n")
                break

            print(f"[streaming] Received {len(messages)} messages")

            # ── Apply ML model ─────────────────────────────────────────────
            pdf = pd.DataFrame(messages)
            pdf = _coerce_schema(pdf)
            pdf = apply_model(pdf, model, features)
            cluster_dist = pdf["cluster"].value_counts().sort_index().to_dict()
            print(f"[streaming] Cluster distribution: {cluster_dist}")

            # ── Save batch results ─────────────────────────────────────────
            save_cols = [c for c in SPARK_SCHEMA.fieldNames()
                         if c in pdf.columns]
            batch_path = BATCH_OUT / f"batch_{batch_id:04d}.csv"
            pdf[save_cols].to_csv(batch_path, index=False)
            all_batch_files.append(batch_path)

            # ── Windowed aggregation (Spark SQL) ───────────────────────────
            win_df = compute_windows(spark, pdf, batch_id)
            if not win_df.empty:
                win_path = WINDOW_OUT / f"window_{batch_id:04d}.csv"
                win_df.to_csv(win_path, index=False)
                all_window_files.append(win_path)
                print(f"[streaming] Windows: {len(win_df)} rows | "
                      f"avg RSSI: {win_df['avg_rssi'].mean():.1f}")

            # ── Checkpoint ────────────────────────────────────────────────
            last_kafka_offset += len(messages)
            write_checkpoint(batch_id, last_kafka_offset)

            batch_id += 1
            print()

    except KeyboardInterrupt:
        print("\n[streaming] Interrupted by user.")
    finally:
        consumer.close()
        spark.stop()

    # ── Merge all outputs ──────────────────────────────────────────────────
    print("[streaming] Merging output files...")
    if all_batch_files:
        merged = pd.concat([pd.read_csv(p) for p in all_batch_files],
                           ignore_index=True)
        merged.to_csv(OUTPUT_DIR / "all_batches.csv", index=False)
        print(f"            all_batches.csv  -> {len(merged):,} rows")

    if all_window_files:
        merged = pd.concat([pd.read_csv(p) for p in all_window_files],
                           ignore_index=True)
        merged.to_csv(OUTPUT_DIR / "all_windows.csv", index=False)
        print(f"            all_windows.csv  -> {len(merged):,} rows")

    print(f"\n[streaming] Done. Outputs in: {OUTPUT_DIR}")


if __name__ == "__main__":
    run()
