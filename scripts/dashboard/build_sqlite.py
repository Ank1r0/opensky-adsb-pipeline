"""
build_sqlite.py
Loads all relevant outputs from Tasks 04-11 into a single SQLite database
that Metabase can connect to as a BI data source.

Metabase cannot read CSV / Parquet files directly — it requires a database
connection.  SQLite is the simplest backend: it is a single file, supports
read-only sharing via a Docker bind-mount, and needs no separate server.

Tables created in data_examples/dashboard/adsb_dashboard.sqlite:

  signal_quality          5 rows     — RSSI category breakdown (Task 04 EDA)
  sensor_rankings        20 rows     — top sensors by message count (Task 05)
  sensor_type_comparison  4 rows     — sensor-type level KPIs (Task 05)
  cluster_centroids       3 rows     — K-Means centroids (Task 07/10)
  all_batches         5,000 rows     — per-message cluster labels (Task 10)
  all_windows            17 rows     — windowed aggregation results (Task 10)
  pagerank_top20         20 rows     — top aircraft by PageRank (Task 11)
  degree_distribution 54,731 rows    — node degrees (Task 11)
  community_assignments 211 rows     — sensor communities (Task 11)

Usage:
    python scripts/dashboard/build_sqlite.py
"""

from pathlib import Path
import sqlite3
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
OUT  = ROOT / "data_examples" / "dashboard" / "adsb_dashboard.sqlite"

# (csv_path, table_name) — order intentional, mirrors the dashboard layout.
SOURCES: list[tuple[str, str]] = [
    ("data_examples/big_data_processing/analytics/signal_quality_sample.csv",
     "signal_quality"),
    ("data_examples/big_data_processing/analytics/sensor_rankings_sample.csv",
     "sensor_rankings"),
    ("data_examples/big_data_processing/analytics/sensor_type_comparison_sample.csv",
     "sensor_type_comparison"),
    ("data_examples/big_data_processing/analytics/sensor_performance_sample.csv",
     "sensor_performance"),
    ("data_examples/big_data_processing/analytics/temporal_activity_sample.csv",
     "temporal_activity"),
    ("data_examples/streaming_analytics/cluster_centroids.csv",
     "cluster_centroids"),
    ("data_examples/streaming_analytics/all_batches.csv",
     "all_batches"),
    ("data_examples/streaming_analytics/all_windows.csv",
     "all_windows"),
    ("data_examples/graph_mining/pagerank_top20.csv",
     "pagerank_top20"),
    ("data_examples/graph_mining/degree_distribution.csv",
     "degree_distribution"),
    ("data_examples/graph_mining/community_assignments.csv",
     "community_assignments"),
]


def main() -> None:
    print(f"=== Building SQLite dashboard database ===\n")
    OUT.parent.mkdir(parents=True, exist_ok=True)

    # Write IN PLACE — do not delete/recreate the file. Replacing the file
    # changes its inode, which breaks any tool holding an open handle to it
    # (e.g. a running Metabase container bind-mounted to this file), leaving
    # the dashboard showing an empty database. Each table is replaced and any
    # stale tables are dropped, so the rebuild stays fully reproducible while
    # the file inode remains stable.
    conn = sqlite3.connect(str(OUT))
    try:
        keep = {table for _, table in SOURCES}
        cur = conn.cursor()
        cur.execute("SELECT name FROM sqlite_master WHERE type='table'")
        for (existing,) in cur.fetchall():
            if existing not in keep and not existing.startswith("sqlite_"):
                cur.execute(f'DROP TABLE IF EXISTS "{existing}"')
        conn.commit()

        for rel_path, table in SOURCES:
            src = ROOT / rel_path
            if not src.exists():
                print(f"  [skip] {table:<25} (missing: {rel_path})")
                continue
            df = pd.read_csv(src)
            df.to_sql(table, conn, if_exists="replace", index=False)
            print(f"  [ok]   {table:<25}  {len(df):>7,} rows  "
                  f"<- {rel_path}")
        conn.commit()
        conn.execute("VACUUM")
    finally:
        conn.close()

    size_kb = OUT.stat().st_size / 1024
    print(f"\nWrote: {OUT}")
    print(f"Size : {size_kb:,.0f} KB")


if __name__ == "__main__":
    main()
