"""
producer.py
ADS-B Kafka Producer — OpenSky Stream Processing (Task 09)

Reads the cleaned ADS-B Parquet dataset produced by the Task 04/05 pipeline and
replays it as a simulated live stream, publishing one JSON message per ADS-B record
to the Kafka topic 'adsb-stream'.

Usage:
    # Ensure Kafka is running first:
    #   docker compose up -d
    python scripts/streaming/producer.py

Dependencies:
    pip install confluent-kafka pandas pyarrow
"""

import json
import time
import sys
from pathlib import Path
from datetime import datetime, timezone

import pandas as pd
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

# ── Configuration ─────────────────────────────────────────────────────────────

ROOT          = Path(__file__).resolve().parents[2]
INPUT_PARQUET = ROOT / "data_examples" / "big_data_processing" / "cleaned.parquet"

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC           = "adsb-stream"
MESSAGE_LIMIT   = 5000       # set to None to stream all 621,440 rows
DELAY_SECONDS   = 0.01       # 10 ms between messages -> ~100 msg/s

PAYLOAD_COLS = [
    "sensorSerialNumber", "sensorType",
    "sensorLatitude", "sensorLongitude", "sensorAltitude",
    "timeAtServer", "RSSIPacket",
    "DF", "TypeCode", "ICAO",
    "Altitude_ft", "Speed_kt", "Heading_deg", "VertRate_fpm",
    "aircraft_lat", "aircraft_lon",
]


# ── Helpers ───────────────────────────────────────────────────────────────────

def ensure_topic() -> None:
    """Create the topic if it does not already exist."""
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
    meta  = admin.list_topics(timeout=5)
    if TOPIC not in meta.topics:
        admin.create_topics([NewTopic(TOPIC, num_partitions=1, replication_factor=1)])
        print(f"[producer] Created topic: {TOPIC}")


def delivery_report(err, msg) -> None:
    """Called once per message by confluent-kafka on delivery confirmation."""
    if err:
        print(f"[producer] Delivery failed: {err}")


def load_data() -> pd.DataFrame:
    if not INPUT_PARQUET.exists():
        print(f"[producer] ERROR: Input file not found: {INPUT_PARQUET}")
        sys.exit(1)

    print(f"[producer] Loading {INPUT_PARQUET.name}...")
    df = pd.read_parquet(INPUT_PARQUET)
    print(f"[producer] Dataset: {df.shape[0]:,} rows x {df.shape[1]} columns")

    cols = [c for c in PAYLOAD_COLS if c in df.columns]
    df   = df[cols].copy()

    if MESSAGE_LIMIT is not None:
        df = df.head(MESSAGE_LIMIT)
        print(f"[producer] Limiting to {MESSAGE_LIMIT:,} messages (MESSAGE_LIMIT cap)")

    df = df.where(pd.notnull(df), None)
    return df


# ── Main ──────────────────────────────────────────────────────────────────────

def run() -> None:
    print("=== ADS-B Kafka Producer ===")
    print(f"Topic: {TOPIC}  |  Broker: {KAFKA_BOOTSTRAP}")
    print(f"Delay: {DELAY_SECONDS * 1000:.0f} ms/message\n")

    df = load_data()

    ensure_topic()

    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})
    print(f"[producer] Connected to Kafka at {KAFKA_BOOTSTRAP}\n")

    sent  = 0
    start = time.time()

    for _, row in df.iterrows():
        payload = row.to_dict()
        payload["produce_timestamp"] = datetime.now(timezone.utc).isoformat()
        payload["sequence_number"]   = sent + 1

        producer.produce(
            TOPIC,
            value=json.dumps(payload).encode("utf-8"),
            callback=delivery_report,
        )
        producer.poll(0)   # trigger delivery callbacks without blocking
        sent += 1

        if sent % 500 == 0:
            elapsed = time.time() - start
            rate    = sent / elapsed if elapsed > 0 else 0
            print(f"[producer] Sent {sent:>5} messages | {rate:.1f} msg/s | "
                  f"elapsed {elapsed:.1f}s")

        time.sleep(DELAY_SECONDS)

    producer.flush()
    elapsed = time.time() - start
    print(f"\n[producer] Done -- {sent:,} messages sent in {elapsed:.2f}s "
          f"({sent/elapsed:.1f} msg/s)")
    producer.close()


if __name__ == "__main__":
    run()
