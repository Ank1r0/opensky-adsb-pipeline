"""
consumer.py
ADS-B Kafka Consumer — OpenSky Stream Processing (Task 09)

Subscribes to the 'adsb-stream' Kafka topic, processes each incoming ADS-B
message, applies two stream analytics layers, and writes results to disk:

  1. Raw message log  — consumed messages with Kafka metadata appended
                        -> data_examples/streaming/consumed_sample.csv

  2. Tumbling-window aggregation (10-second windows) — per-sensor message
     counts and average RSSI within each window
                        -> data_examples/streaming/window_aggregation.csv

  3. Anomaly detection — messages where VertRate_fpm < -2000 fpm
                        -> data_examples/streaming/anomalies.csv

Usage:
    # Terminal 1: docker compose up -d
    # Terminal 2: python scripts/streaming/consumer.py   (start first)
    # Terminal 3: python scripts/streaming/producer.py

Dependencies:
    pip install confluent-kafka pandas
"""

import json
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from confluent_kafka import Consumer, KafkaError, KafkaException

# ── Configuration ─────────────────────────────────────────────────────────────

ROOT       = Path(__file__).resolve().parents[2]
OUTPUT_DIR = ROOT / "data_examples" / "streaming"

KAFKA_BOOTSTRAP  = "localhost:9092"
TOPIC            = "adsb-stream"
GROUP_ID         = "adsb-consumer-group"
CONSUME_LIMIT    = 5000   # stop after this many messages; set None for Ctrl+C only
IDLE_TIMEOUT_SEC = 15     # exit if no messages arrive for this many seconds

WINDOW_SIZE_SEC   = 10
STEEP_DESCENT_FPM = -2000
LOW_ALTITUDE_FT   = 500


# ── Stream analytics ──────────────────────────────────────────────────────────

class WindowAggregator:
    def __init__(self, window_size: int = WINDOW_SIZE_SEC):
        self.window_size           = window_size
        self.windows: list[dict]   = []
        self._current_window_start = self._floor(time.time())
        self._counts               = defaultdict(int)
        self._rssi_sum             = defaultdict(float)

    def _floor(self, t: float) -> float:
        return (t // self.window_size) * self.window_size

    def ingest(self, sensor_id, rssi, ts: float) -> None:
        w = self._floor(ts)
        if w != self._current_window_start:
            self._flush()
            self._current_window_start = w
        self._counts[sensor_id]   += 1
        self._rssi_sum[sensor_id] += rssi if rssi is not None else 0

    def _flush(self) -> None:
        if not self._counts:
            return
        s = datetime.fromtimestamp(self._current_window_start, tz=timezone.utc).isoformat()
        e = datetime.fromtimestamp(self._current_window_start + self.window_size,
                                   tz=timezone.utc).isoformat()
        for sid, cnt in self._counts.items():
            self.windows.append({
                "window_start":       s,
                "window_end":         e,
                "sensorSerialNumber": sid,
                "message_count":      cnt,
                "avg_rssi":           round(self._rssi_sum[sid] / cnt, 2),
            })
        self._counts.clear()
        self._rssi_sum.clear()

    def finalise(self) -> None:
        self._flush()


def is_anomaly(msg: dict) -> bool:
    vr  = msg.get("VertRate_fpm")
    alt = msg.get("Altitude_ft")
    if vr is None:
        return False
    if vr < STEEP_DESCENT_FPM:
        return True
    if alt is not None and alt < LOW_ALTITUDE_FT and vr < -500:
        return True
    return False


# ── Main ──────────────────────────────────────────────────────────────────────

def run() -> None:
    print("=== ADS-B Kafka Consumer ===")
    print(f"Broker: {KAFKA_BOOTSTRAP}  |  Window: {WINDOW_SIZE_SEC}s\n")

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    consumer = Consumer({
        "bootstrap.servers":  KAFKA_BOOTSTRAP,
        "group.id":           GROUP_ID,
        "auto.offset.reset":  "earliest",
        "enable.auto.commit": True,
    })
    consumer.subscribe([TOPIC])
    print(f"[consumer] Connected | Topic: {TOPIC} | Group: {GROUP_ID}\n")

    aggregator  = WindowAggregator()
    raw_records : list[dict] = []
    anomalies   : list[dict] = []

    consumed    = 0
    idle_since  = time.time()
    start_ts    = time.time()

    try:
        while True:
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                if time.time() - idle_since > IDLE_TIMEOUT_SEC:
                    print(f"\n[consumer] No messages for {IDLE_TIMEOUT_SEC}s -- stopping.")
                    break
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise KafkaException(msg.error())

            idle_since  = time.time()
            consume_ts  = time.time()
            consume_dt  = datetime.now(timezone.utc).isoformat()
            data        = json.loads(msg.value().decode("utf-8"))

            # latency
            latency_ms = None
            pts = data.get("produce_timestamp", "")
            if pts:
                try:
                    latency_ms = round(
                        (consume_ts - datetime.fromisoformat(pts).timestamp()) * 1000, 2
                    )
                except ValueError:
                    pass

            enriched = {
                **data,
                "kafka_topic":           msg.topic(),
                "kafka_partition":       msg.partition(),
                "kafka_offset":          msg.offset(),
                "consume_timestamp":     consume_dt,
                "processing_latency_ms": latency_ms,
            }

            aggregator.ingest(data.get("sensorSerialNumber"),
                              data.get("RSSIPacket"), consume_ts)

            if is_anomaly(data):
                enriched["anomaly_reason"] = (
                    "steep_descent"
                    if (data.get("VertRate_fpm") or 0) < STEEP_DESCENT_FPM
                    else "low_altitude_descent"
                )
                anomalies.append(enriched)

            raw_records.append(enriched)
            consumed += 1

            if consumed % 500 == 0:
                elapsed = time.time() - start_ts
                print(f"[consumer] Consumed {consumed:>5} | "
                      f"{consumed/elapsed:.1f} msg/s | anomalies: {len(anomalies)}")

            if CONSUME_LIMIT and consumed >= CONSUME_LIMIT:
                print(f"\n[consumer] Reached CONSUME_LIMIT ({CONSUME_LIMIT}). Stopping.")
                break

    finally:
        consumer.close()

    aggregator.finalise()

    elapsed = time.time() - start_ts
    print(f"\n[consumer] Finished -- {consumed:,} messages in {elapsed:.2f}s")
    print(f"[consumer] Windows completed: {len(aggregator.windows)}")
    print(f"[consumer] Anomalies detected: {len(anomalies)}")

    _save_csv(raw_records,         OUTPUT_DIR / "consumed_sample.csv",    "consumed records")
    _save_csv(aggregator.windows,  OUTPUT_DIR / "window_aggregation.csv", "window aggregation")
    _save_csv(anomalies,           OUTPUT_DIR / "anomalies.csv",          "anomalies")

    print(f"\n[consumer] Outputs written to {OUTPUT_DIR}")


def _save_csv(records: list[dict], path: Path, label: str) -> None:
    if records:
        pd.DataFrame(records).to_csv(path, index=False)
        print(f"           {path.name:<35} {len(records):>5} rows  ({label})")
    else:
        path.write_text("# No records\n")
        print(f"           {path.name:<35}     0 rows  ({label})")


if __name__ == "__main__":
    run()
