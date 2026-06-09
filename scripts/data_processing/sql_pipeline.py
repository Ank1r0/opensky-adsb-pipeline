"""
sql_pipeline.py
Spark SQL analytics pipeline for OpenSky ADS-B sensor network data.

Reads the cleaned Parquet dataset produced by Task 04 (pipeline.py),
registers it as a SQL view, and runs five Spark SQL queries covering:
  1. Sensor performance and coverage analysis
  2. Sub-second message rate analysis (sample spans only 4.56 seconds)
  3. Signal quality distribution
  4. Top/bottom performing sensors (window functions)
  5. Sensor type distribution and comparison

Each query result is written to:
  - Parquet : data_examples/big_data_processing/analytics/<query_name>.parquet
  - CSV     : data_examples/big_data_processing/analytics/<query_name>_sample.csv
              (first 50 rows — for inspection without opening Parquet)

Usage:
    python scripts/data_processing/sql_pipeline.py

Requires:
    pip install pyspark pyarrow pandas
    Java 11 or 17 (JAVA_HOME must be set)
"""

import sys
from pathlib import Path

import pandas as pd
from pyspark.sql import SparkSession

sys.path.append(str(Path(__file__).resolve().parents[1]))  # adds scripts/ to path
from config import BIG_DATA_OUTPUT_DIR, ANALYTICS_OUTPUT_DIR


# ── Spark session ─────────────────────────────────────────────────────────────


def create_spark() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName("OpenSky Task05 SQL Pipeline")
        .master("local[*]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    # Quiet the JVM logger (suppresses repeated WindowExec partition warnings).
    spark.sparkContext.setLogLevel("ERROR")
    return spark


# ── Helpers ───────────────────────────────────────────────────────────────────


def save_result(result, name: str, out_dir: Path, sample_rows: int = 50) -> None:
    """
    Save a Spark DataFrame query result to Parquet and a CSV sample.

    Args:
        result:      Spark DataFrame (query result).
        name:        Short identifier used as filename (e.g. 'sensor_performance').
        out_dir:     Directory where files are written.
        sample_rows: Number of rows to include in the CSV sample.
    """
    out_dir.mkdir(parents=True, exist_ok=True)

    # ── Parquet (full result) ─────────────────────────────────────────────
    parquet_path = out_dir / f"{name}.parquet"
    result.toPandas().to_parquet(parquet_path, index=False)
    print(f"  Parquet → {parquet_path}")

    # ── CSV sample ───────────────────────────────────────────────────────
    csv_path = out_dir / f"{name}_sample.csv"
    result.limit(sample_rows).toPandas().to_csv(csv_path, index=False)
    print(f"  CSV     → {csv_path}  ({sample_rows} rows)")


# ── Pipeline ─────────────────────────────────────────────────────────────────


def run_sql_pipeline() -> None:
    input_parquet = BIG_DATA_OUTPUT_DIR / "cleaned.parquet"

    if not input_parquet.exists():
        sys.exit(
            f"ERROR: Cleaned Parquet not found at {input_parquet}.\n"
            "Run scripts/data_processing/pipeline.py first."
        )

    print("=" * 70)
    print("TASK 05: SPARK SQL QUERIES — SENSOR NETWORK ANALYSIS")
    print("=" * 70)
    print(f"\n  Input  : {input_parquet}")
    print(f"  Output : {ANALYTICS_OUTPUT_DIR}\n")

    spark = create_spark()
    spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")

    # ── Load cleaned dataset ──────────────────────────────────────────────
    print("Loading cleaned Parquet dataset...")
    df_cleaned = spark.read.parquet(str(input_parquet))
    total_rows = df_cleaned.count()
    print(f"  ✓ Loaded {total_rows:,} rows, {len(df_cleaned.columns)} columns")

    df_cleaned.createOrReplaceTempView("sensor_data")
    print("  ✓ View 'sensor_data' registered\n")

    # ── Query 1: Sensor Performance & Coverage Analysis ───────────────────
    print("=" * 70)
    print("QUERY 1: SENSOR PERFORMANCE & COVERAGE ANALYSIS")
    print("Purpose: Identify top-performing sensors and signal quality")
    print("-" * 70)

    query1 = """
        SELECT
            sensorType,
            sensorSerialNumber,
            COUNT(*)                    AS total_messages,
            ROUND(AVG(RSSIPacket), 2)   AS avg_signal_strength,
            MIN(RSSIPacket)             AS min_signal,
            MAX(RSSIPacket)             AS max_signal,
            ROUND(STDDEV(RSSIPacket), 2) AS signal_stddev
        FROM sensor_data
        GROUP BY sensorType, sensorSerialNumber
        ORDER BY total_messages DESC
        LIMIT 20
    """

    result1 = spark.sql(query1)
    print("\nTop 20 Sensors by Message Count:")
    result1.show(20, truncate=False)
    save_result(result1, "sensor_performance", ANALYTICS_OUTPUT_DIR)

    # ── Query 2: Sub-second Message Rate Analysis ─────────────────────────
    # All 300k rows fall within a 4.56-second window (16:00:00–16:00:04 UTC).
    # Grouping by hour produces a single row with no analytical value, so we
    # group by whole-second offset from the capture start instead.
    CAPTURE_START_TS = 1483977600  # 2017-01-09 16:00:00 UTC

    print("\n" + "=" * 70)
    print("QUERY 2: SUB-SECOND MESSAGE RATE ANALYSIS")
    print("Purpose: Message volume and signal strength per second of the 4.56-second capture window")
    print("-" * 70)

    query2 = f"""
        SELECT
            CAST(FLOOR(timeAtServer - {CAPTURE_START_TS}) AS INT) AS second_offset,
            COUNT(*)                                               AS message_count,
            COUNT(DISTINCT sensorSerialNumber)                     AS active_sensors,
            ROUND(AVG(RSSIPacket), 2)                              AS avg_signal
        FROM sensor_data
        GROUP BY CAST(FLOOR(timeAtServer - {CAPTURE_START_TS}) AS INT)
        ORDER BY second_offset
    """

    result2 = spark.sql(query2)
    print("\nMessage Rate by Second Offset (0 = 16:00:00 UTC):")
    result2.show(truncate=False)
    save_result(result2, "temporal_activity", ANALYTICS_OUTPUT_DIR)

    # ── Query 3: Signal Quality Distribution ──────────────────────────────
    print("\n" + "=" * 70)
    print("QUERY 3: SIGNAL QUALITY DISTRIBUTION")
    print("Purpose: Categorise and analyse signal quality across the network")
    print("-" * 70)

    query3 = """
        SELECT
            CASE
                WHEN RSSIPacket >= 200 THEN 'Excellent (200+)'
                WHEN RSSIPacket >= 150 THEN 'Good (150-199)'
                WHEN RSSIPacket >= 100 THEN 'Fair (100-149)'
                WHEN RSSIPacket >= 50  THEN 'Poor (50-99)'
                ELSE 'Very Poor (<50)'
            END                                                          AS signal_category,
            COUNT(*)                                                     AS message_count,
            ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER(), 2)           AS percentage,
            ROUND(AVG(RSSIPacket), 2)                                    AS avg_signal
        FROM sensor_data
        GROUP BY signal_category
        ORDER BY avg_signal DESC
    """

    result3 = spark.sql(query3)
    print("\nSignal Quality Categories:")
    result3.show(truncate=False)
    save_result(result3, "signal_quality", ANALYTICS_OUTPUT_DIR)

    # ── Query 4: Top/Bottom Performing Sensors (Window Functions) ─────────
    print("\n" + "=" * 70)
    print("QUERY 4: TOP / BOTTOM PERFORMING SENSORS (WINDOW FUNCTIONS)")
    print("Purpose: Rank sensors by message volume and average signal strength")
    print("-" * 70)

    query4 = """
        WITH sensor_metrics AS (
            SELECT
                sensorSerialNumber,
                sensorType,
                COUNT(*)                    AS total_messages,
                ROUND(AVG(RSSIPacket), 2)   AS avg_signal_strength
            FROM sensor_data
            GROUP BY sensorSerialNumber, sensorType
        ),
        ranked_sensors AS (
            SELECT
                sensorSerialNumber,
                sensorType,
                total_messages,
                avg_signal_strength,
                RANK() OVER (ORDER BY total_messages    DESC) AS message_rank,
                RANK() OVER (ORDER BY avg_signal_strength DESC) AS signal_rank
            FROM sensor_metrics
        )
        SELECT *
        FROM ranked_sensors
        WHERE message_rank <= 10 OR signal_rank <= 10
        ORDER BY message_rank
    """

    result4 = spark.sql(query4)
    print("\nTop Ranked Sensors:")
    result4.show(20, truncate=False)
    save_result(result4, "sensor_rankings", ANALYTICS_OUTPUT_DIR)

    # ── Query 5: Sensor Type Distribution & Comparison ────────────────────
    print("\n" + "=" * 70)
    print("QUERY 5: SENSOR TYPE DISTRIBUTION & COMPARISON")
    print("Purpose: Compare sensor types by volume and signal performance")
    print("-" * 70)

    query5 = """
        SELECT
            sensorType,
            COUNT(DISTINCT sensorSerialNumber)              AS unique_sensors,
            COUNT(*)                                        AS total_messages,
            ROUND(AVG(RSSIPacket), 2)                       AS avg_signal_strength,
            ROUND(MIN(RSSIPacket), 2)                       AS min_signal,
            ROUND(MAX(RSSIPacket), 2)                       AS max_signal,
            ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER(), 2) AS pct_of_total_messages
        FROM sensor_data
        GROUP BY sensorType
        ORDER BY total_messages DESC
    """

    result5 = spark.sql(query5)
    print("\nSensor Type Comparison:")
    result5.show(truncate=False)
    save_result(result5, "sensor_type_comparison", ANALYTICS_OUTPUT_DIR)

    # ── Summary ───────────────────────────────────────────────────────────
    print("\n" + "=" * 70)
    print("ALL 5 QUERIES COMPLETED SUCCESSFULLY")
    print("=" * 70)
    print(f"\n  Input rows    : {total_rows:,}")
    print(f"  Queries run   : 5")
    print(f"  Results saved : {ANALYTICS_OUTPUT_DIR}")
    print("\n  Output files:")
    for f in sorted(ANALYTICS_OUTPUT_DIR.glob("*")):
        print(f"    {f.name}")
    print("=" * 70)

    spark.stop()


# ── Entry point ───────────────────────────────────────────────────────────────

if __name__ == "__main__":
    run_sql_pipeline()
