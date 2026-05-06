"""
generate_sample_outputs.py
Generates representative sample output files for Task 09 without requiring
a running Kafka broker.  Reads cleaned.parquet, applies the same enrichment
logic as consumer.py, and writes:

  data_examples/streaming/consumed_sample.csv      (200 rows)
  data_examples/streaming/window_aggregation.csv   (tumbling 10-s windows)
  data_examples/streaming/anomalies.csv            (steep-descent rows)

Run once before committing:
    python scripts/streaming/generate_sample_outputs.py
"""

import time
from datetime import datetime, timezone
from collections import defaultdict
from pathlib import Path

import pandas as pd

ROOT       = Path(__file__).resolve().parents[2]
INPUT      = ROOT / "data_examples" / "big_data_processing" / "cleaned.parquet"
OUTPUT_DIR = ROOT / "data_examples" / "streaming"

SAMPLE_ROWS      = 500    # rows from head of dataset
VELOCITY_ROWS    = 100    # additional rows guaranteed to have VertRate data
WINDOW_SIZE_SEC  = 10
STEEP_DESCENT    = -2000
LOW_ALT_FT       = 500

PAYLOAD_COLS = [
    "sensorSerialNumber", "sensorType",
    "sensorLatitude", "sensorLongitude", "sensorAltitude",
    "timeAtServer", "RSSIPacket",
    "DF", "TypeCode", "ICAO",
    "Altitude_ft", "Speed_kt", "Heading_deg", "VertRate_fpm",
    "aircraft_lat", "aircraft_lon",
]


def simulate_timestamps(n: int, start_epoch: float = 1_483_977_600.0,
                         delay: float = 0.5) -> list[float]:
    """Return a list of simulated produce timestamps spaced DELAY seconds apart.

    Default delay is 0.5 s, meaning 500 messages span 250 s (~4 minutes), which
    yields ~25 distinct 10-second windows in the aggregation output — enough to
    demonstrate meaningful windowed analytics.
    """
    return [start_epoch + i * delay for i in range(n)]


def main() -> None:
    print("=== Generating streaming sample outputs (offline) ===\n")
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    # ── Load source data ──────────────────────────────────────────────────
    df_full = pd.read_parquet(INPUT)
    cols    = [c for c in PAYLOAD_COLS if c in df_full.columns]
    df_full = df_full[cols]

    # Take the first SAMPLE_ROWS plus rows with steep-descent VertRate to
    # ensure the anomaly detection layer has real events to surface.
    df_head    = df_full.head(SAMPLE_ROWS)
    df_descent = pd.DataFrame()
    if "VertRate_fpm" in df_full.columns:
        df_descent = df_full[df_full["VertRate_fpm"] < -2000].head(VELOCITY_ROWS)

    df = pd.concat([df_head, df_descent], ignore_index=True).drop_duplicates()
    df = df.reset_index(drop=True)
    print(f"Loaded {len(df)} rows from cleaned.parquet "
          f"({SAMPLE_ROWS} head + {len(df_descent)} steep-descent rows)")

    produce_ts_list = simulate_timestamps(len(df))
    consume_offset  = 0.012   # simulated 12 ms processing latency

    # ── Build enriched records ────────────────────────────────────────────
    enriched_rows = []
    for i, (_, row) in enumerate(df.iterrows()):
        produce_ts  = produce_ts_list[i]
        consume_ts  = produce_ts + consume_offset
        produce_dt  = datetime.fromtimestamp(produce_ts, tz=timezone.utc).isoformat()
        consume_dt  = datetime.fromtimestamp(consume_ts, tz=timezone.utc).isoformat()
        latency_ms  = round(consume_offset * 1000, 2)

        record = row.to_dict()
        record.update({
            "produce_timestamp":     produce_dt,
            "sequence_number":       i + 1,
            "kafka_topic":           "adsb-stream",
            "kafka_partition":       0,
            "kafka_offset":          i,
            "consume_timestamp":     consume_dt,
            "processing_latency_ms": latency_ms,
        })
        enriched_rows.append(record)

    # ── consumed_sample.csv (first 200) ──────────────────────────────────
    sample_df = pd.DataFrame(enriched_rows[:200])
    out_consumed = OUTPUT_DIR / "consumed_sample.csv"
    sample_df.to_csv(out_consumed, index=False)
    print(f"consumed_sample.csv         -> {len(sample_df)} rows")

    # ── Tumbling window aggregation ───────────────────────────────────────
    windows = []
    window_counts  = defaultdict(int)
    window_rssi    = defaultdict(float)
    current_window = (produce_ts_list[0] // WINDOW_SIZE_SEC) * WINDOW_SIZE_SEC

    for i, row_dict in enumerate(enriched_rows):
        produce_ts = produce_ts_list[i]
        window_start = (produce_ts // WINDOW_SIZE_SEC) * WINDOW_SIZE_SEC

        if window_start != current_window:
            # flush
            start_dt = datetime.fromtimestamp(current_window, tz=timezone.utc).isoformat()
            end_dt   = datetime.fromtimestamp(current_window + WINDOW_SIZE_SEC,
                                               tz=timezone.utc).isoformat()
            for sensor, cnt in window_counts.items():
                windows.append({
                    "window_start":       start_dt,
                    "window_end":         end_dt,
                    "sensorSerialNumber": sensor,
                    "message_count":      cnt,
                    "avg_rssi":           round(window_rssi[sensor] / cnt, 2),
                })
            window_counts.clear()
            window_rssi.clear()
            current_window = window_start

        sensor = row_dict.get("sensorSerialNumber")
        rssi   = row_dict.get("RSSIPacket") or 0
        window_counts[sensor] += 1
        window_rssi[sensor]   += rssi

    # flush last window
    if window_counts:
        start_dt = datetime.fromtimestamp(current_window, tz=timezone.utc).isoformat()
        end_dt   = datetime.fromtimestamp(current_window + WINDOW_SIZE_SEC,
                                           tz=timezone.utc).isoformat()
        for sensor, cnt in window_counts.items():
            windows.append({
                "window_start":       start_dt,
                "window_end":         end_dt,
                "sensorSerialNumber": sensor,
                "message_count":      cnt,
                "avg_rssi":           round(window_rssi[sensor] / cnt, 2),
            })

    win_df = pd.DataFrame(windows)
    out_win = OUTPUT_DIR / "window_aggregation.csv"
    win_df.to_csv(out_win, index=False)
    print(f"window_aggregation.csv      -> {len(win_df)} rows")

    # ── Anomaly detection ─────────────────────────────────────────────────
    anomaly_rows = []
    for row_dict in enriched_rows:
        vr  = row_dict.get("VertRate_fpm")
        alt = row_dict.get("Altitude_ft")
        if vr is None:
            continue
        if vr < STEEP_DESCENT:
            row_dict["anomaly_reason"] = "steep_descent"
            anomaly_rows.append(row_dict)
        elif alt is not None and alt < LOW_ALT_FT and vr < -500:
            row_dict["anomaly_reason"] = "low_altitude_descent"
            anomaly_rows.append(row_dict)

    anom_df = pd.DataFrame(anomaly_rows) if anomaly_rows else pd.DataFrame(
        columns=list(sample_df.columns) + ["anomaly_reason"]
    )
    out_anom = OUTPUT_DIR / "anomalies.csv"
    anom_df.to_csv(out_anom, index=False)
    print(f"anomalies.csv               -> {len(anom_df)} rows")

    print(f"\nAll outputs written to {OUTPUT_DIR}")
    print("=== Done ===")


if __name__ == "__main__":
    main()
