"""
pipeline.py
PySpark data processing pipeline for OpenSky ADS-B data.

Reads raw Avro data (local file or Azure Blob URL), applies transformations
and a data cleaning pipeline, and writes the cleaned result as Parquet.

Usage:
    # local sample file
    python scripts/data_processing/pipeline.py --sample 5000

    # blob URL (public or SAS-signed)
    python scripts/data_processing/pipeline.py --url https://openskys22734.blob.core.windows.net/opensky-data/sample_300000.avro

Requires:
    pip install pyspark pyModeS fastavro requests
    Java 11 or 17 must be installed (JAVA_HOME set)

Note on Avro reading:
    spark-avro is not used because version 4.1.1 is not yet published to Maven.
    Instead, fastavro reads the file into records which are handed to Spark
    as a DataFrame — this is functionally equivalent for local processing.
"""

import argparse
import sys
import tempfile
from pathlib import Path

import fastavro
import requests
from tqdm import tqdm
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    FloatType,
    DoubleType,
    LongType,
)
from pyspark.sql.window import Window

sys.path.append(str(Path(__file__).resolve().parents[1]))  # adds scripts/ to path
from config import AVRO_PATH, BIG_DATA_SOURCE_DIR, BIG_DATA_OUTPUT_DIR, get_sample_path
from decode import decode_message
# run_eda is imported lazily inside run_pipeline (see below) so that this
# module loads whether it is run as a script (python scripts/.../pipeline.py)
# or imported as a package module (from main.py).


# ── Spark session ────────────────────────────────────────────────────────────


def create_spark() -> SparkSession:
    """Create a local Spark session — no extra JARs needed."""
    return (
        SparkSession.builder
        .appName("OpenSky Pipeline")
        .master("local[*]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


# ── Avro reading ─────────────────────────────────────────────────────────────


def _read_avro_records(path: Path) -> tuple[list[dict], dict]:
    """Read all records from a local Avro file using fastavro."""
    records = []
    with open(path, "rb") as f:
        reader = fastavro.reader(f)
        schema = reader.writer_schema
        total = None
        with tqdm(desc="Reading Avro", unit="rows") as bar:
            for record in reader:
                records.append(record)
                bar.update(1)
    print(f"  Read {len(records):,} records from {path.name}")
    return records, schema


def _download_avro(url: str) -> Path:
    """
    Download an Avro file from Azure Blob Storage to a temp file.

    Authentication priority (reads from .env):
      1. AZURE_STORAGE_CONNECTION_STRING  (full access)
      2. AZURE_STORAGE_SAS_TOKEN          (read-only, append to URL)
      3. Plain requests                   (only works if blob is public)
    """
    import os
    from dotenv import load_dotenv
    load_dotenv()

    tmp = tempfile.NamedTemporaryFile(suffix=".avro", delete=False)
    tmp.close()
    tmp_path = Path(tmp.name)

    conn_str  = os.getenv("AZURE_STORAGE_CONNECTION_STRING")
    sas_token = os.getenv("AZURE_STORAGE_SAS_TOKEN")

    # ── Option 1: connection string (account owner) ───────────────────────────
    if conn_str:
        from azure.storage.blob import BlobServiceClient

        # Parse container and blob name from the URL
        # URL format: https://<account>.blob.core.windows.net/<container>/<blob>
        parts     = url.replace("https://", "").split("/")
        container = parts[1]
        blob_name = "/".join(parts[2:])

        print(f"  Downloading via connection string → {blob_name}")
        client      = BlobServiceClient.from_connection_string(conn_str)
        blob_client = client.get_blob_client(container=container, blob=blob_name)

        props      = blob_client.get_blob_properties()
        total_size = props.size
        stream     = blob_client.download_blob(max_concurrency=4)

        with open(tmp_path, "wb") as f, tqdm(
            total=total_size, unit="B", unit_scale=True, desc="Downloading"
        ) as bar:
            for chunk in stream.chunks():
                f.write(chunk)
                bar.update(len(chunk))

    # ── Option 2: SAS token (read-only, for evaluators) ───────────────────────
    elif sas_token:
        sas_url = f"{url}?{sas_token}" if "?" not in url else f"{url}&{sas_token}"
        print(f"  Downloading via SAS token...")
        response   = requests.get(sas_url, stream=True)
        response.raise_for_status()
        total_size = int(response.headers.get("Content-Length", 0))

        with open(tmp_path, "wb") as f, tqdm(
            total=total_size, unit="B", unit_scale=True, desc="Downloading"
        ) as bar:
            for chunk in response.iter_content(chunk_size=1024 * 1024):
                f.write(chunk)
                bar.update(len(chunk))

    # ── Option 3: public access (fallback) ────────────────────────────────────
    else:
        print("  ⚠  No Azure credentials found in .env — trying public access...")
        response   = requests.get(url, stream=True)
        response.raise_for_status()
        total_size = int(response.headers.get("Content-Length", 0))

        with open(tmp_path, "wb") as f, tqdm(
            total=total_size, unit="B", unit_scale=True, desc="Downloading"
        ) as bar:
            for chunk in response.iter_content(chunk_size=1024 * 1024):
                f.write(chunk)
                bar.update(len(chunk))

    print(f"  ✓ Downloaded to temp file")
    return tmp_path


def load_source(source) -> tuple[list[dict], dict]:
    """
    Load Avro records from either a local Path or a URL string.

    Args:
        source: Path object (local file) or str (http/https URL)

    Returns:
        (records list, avro schema dict)
    """
    if isinstance(source, str) and source.startswith("http"):
        tmp_path = _download_avro(source)
        records, schema = _read_avro_records(tmp_path)
        tmp_path.unlink()  # clean up temp file
        return records, schema
    else:
        return _read_avro_records(Path(source))


# ── Avro → Spark DataFrame schema ────────────────────────────────────────────

# Fixed schema matching the OpenSky Avro fields
AVRO_SPARK_SCHEMA = StructType([
    StructField("sensorType",         StringType()),
    StructField("sensorLatitude",     DoubleType()),
    StructField("sensorLongitude",    DoubleType()),
    StructField("sensorAltitude",     DoubleType()),
    StructField("timeAtServer",       DoubleType()),
    StructField("timeAtSensor",       DoubleType()),
    StructField("timestamp",          DoubleType()),
    StructField("rawMessage",         StringType()),
    StructField("sensorSerialNumber", LongType()),
    StructField("RSSIPacket",         DoubleType()),
    StructField("RSSIPreamble",       DoubleType()),
    StructField("SNR",                DoubleType()),
    StructField("confidence",         DoubleType()),
])


# ── Decode UDF ───────────────────────────────────────────────────────────────

DECODE_SCHEMA = StructType([
    StructField("DF",              IntegerType()),
    StructField("ICAO",            StringType()),
    StructField("TypeCode",        IntegerType()),
    StructField("Callsign",        StringType()),
    StructField("Altitude_ft",     DoubleType()),
    StructField("Speed_kt",        DoubleType()),
    StructField("Heading_deg",     DoubleType()),
    StructField("VertRate_fpm",    DoubleType()),
    StructField("SpeedType",       StringType()),
    StructField("Squawk",          StringType()),
    StructField("SurfaceMovement", StringType()),
    StructField("DecodeError",     StringType()),
    StructField("aircraft_lat",    DoubleType()),
    StructField("aircraft_lon",    DoubleType()),
])


def register_decode_udf():
    """Return a PySpark UDF that wraps decode_message into a Spark struct."""

    @F.udf(returnType=DECODE_SCHEMA)
    def _decode(raw):
        if not raw:
            return None
        d = decode_message(raw)
        return (
            d.get("DF"),
            d.get("ICAO"),
            d.get("TypeCode"),
            d.get("Callsign"),
            float(d["Altitude_ft"])   if d.get("Altitude_ft")   is not None else None,
            float(d["Speed_kt"])      if d.get("Speed_kt")       is not None else None,
            float(d["Heading_deg"])   if d.get("Heading_deg")    is not None else None,
            float(d["VertRate_fpm"])  if d.get("VertRate_fpm")   is not None else None,
            d.get("SpeedType"),
            d.get("Squawk"),
            d.get("SurfaceMovement"),
            d.get("DecodeError"),
            float(d["aircraft_lat"]) if d.get("aircraft_lat") is not None else None,
            float(d["aircraft_lon"]) if d.get("aircraft_lon") is not None else None,
        )

    return _decode


# ── Pipeline ─────────────────────────────────────────────────────────────────


def run_pipeline(source, output_path: Path, skip_eda: bool = False) -> None:
    """
    Full PySpark processing pipeline.

    Args:
        source:      Local Path or blob URL string.
        output_path: Where to write the cleaned Parquet output.
        skip_eda:    If True, skip the EDA step (useful for large runs).

    Steps:
      1. Read Avro via fastavro + decode rawMessage in pandas
         (avoids PySpark UDFs which are unstable on Python 3.14 / Windows)
      2. Drop always-null columns (RSSIPreamble, SNR, confidence)
      3. Hand decoded pandas DataFrame to Spark via Arrow
      4. Remove rows with decode errors
      5. Remove full-row duplicates
      6. Deduplicate multilateration (ICAO + timeAtServer, keep best signal)
      7. Convert timestamps + write Parquet
    """
    import pandas as pd

    print("=== PySpark Processing Pipeline ===\n")
    print(f"  Input  : {source}")
    print(f"  Output : {output_path}\n")

    # ── Step 1: Read Avro + decode rawMessage in pandas ───────────────────
    print("[1/7] Reading Avro and decoding rawMessage...")
    records, _ = load_source(source)
    initial_count = len(records)
    print(f"  Loaded {initial_count:,} records")

    pdf = pd.DataFrame(records)

    print(f"  Decoding rawMessage ({initial_count:,} rows)...")
    with tqdm(total=initial_count, desc="  Decoding", unit="rows") as bar:
        def _decode_row(row):
            bar.update(1)
            return decode_message(
                row["rawMessage"],
                lat_ref=row["sensorLatitude"] if pd.notna(row["sensorLatitude"]) else None,
                lon_ref=row["sensorLongitude"] if pd.notna(row["sensorLongitude"]) else None,
            )
        decoded = pdf[["rawMessage", "sensorLatitude", "sensorLongitude"]].apply(
            lambda row: pd.Series(_decode_row(row)), axis=1
        )

    pdf = pdf.drop(columns=["rawMessage"]).join(decoded)
    print(f"  ✓ Decoded — columns now: {list(pdf.columns)}\n")

    # ── Step 2: Drop always-null columns ─────────────────────────────────
    print("[2/7] Dropping always-null columns (RSSIPreamble, SNR, confidence)...")
    pdf = pdf.drop(columns=["RSSIPreamble", "SNR", "confidence"], errors="ignore")
    print(f"  Remaining columns: {len(pdf.columns)}\n")

    # ── Step 3: pandas → Spark DataFrame via Arrow ───────────────────────
    print("[3/7] Creating Spark DataFrame from pandas (Arrow)...")
    spark = create_spark()
    spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
    df = spark.createDataFrame(pdf)
    print(f"  ✓ Spark DataFrame created — {df.count():,} rows\n")

    # ── Step 4: Remove decode errors ─────────────────────────────────────
    print("[4/7] Filtering decode errors...")
    df_clean    = df.filter(F.col("DecodeError").isNull()).drop("DecodeError")
    after       = df_clean.count()
    error_count = initial_count - after
    print(f"  Removed {error_count:,} rows with decode errors\n")

    # ── Step 5: Remove full-row duplicates ───────────────────────────────
    print("[5/7] Removing full-row duplicates...")
    before   = df_clean.count()
    df_clean = df_clean.dropDuplicates()
    after    = df_clean.count()
    print(f"  Removed {before - after:,} duplicate rows\n")

    # ── Step 6: Deduplicate multilateration ──────────────────────────────
    print("[6/7] Deduplicating multilateration (ICAO + timeAtServer, best signal)...")
    before = df_clean.count()
    window = Window.partitionBy("ICAO", "timeAtServer").orderBy(
        F.col("RSSIPacket").desc()
    )
    df_clean = (
        df_clean
        .withColumn("_rank", F.row_number().over(window))
        .filter(F.col("_rank") == 1)
        .drop("_rank")
    )
    after = df_clean.count()
    print(f"  Removed {before - after:,} multilateration duplicates\n")

    # ── Step 7: Timestamps + Parquet ─────────────────────────────────────
    print("[7/7] Converting timestamps and writing Parquet...")
    df_clean = df_clean.withColumn(
        "timestamp_utc", F.from_unixtime(F.col("timeAtServer"))
    )
    output_path.mkdir(parents=True, exist_ok=True)

    # Collect to pandas and write via pyarrow — avoids the Hadoop/winutils
    # requirement on Windows (HADOOP_HOME unset → RawLocalFileSystem crash).
    # The output is a standard single-file Parquet readable by Spark, pandas,
    # DuckDB, and any Arrow-compatible tool.
    final_pd    = df_clean.toPandas()
    final_count = len(final_pd)
    out_file    = output_path / "cleaned.parquet"
    final_pd.to_parquet(out_file, index=False)
    print(f"  ✓ Written {final_count:,} rows → {out_file}\n")

    # ── Summary ──────────────────────────────────────────────────────────
    print("=" * 50)
    print("  PIPELINE SUMMARY")
    print("=" * 50)
    print(f"  Input rows       : {initial_count:,}")
    print(f"  Output rows      : {final_count:,}")
    print(f"  Rows removed     : {initial_count - final_count:,}")
    print(f"  Reduction        : {(1 - final_count / initial_count) * 100:.1f}%")
    print(f"  Output format    : Parquet (single file)")
    print(f"  Output path      : {out_file}")
    print("=" * 50)

    # ── EDA ───────────────────────────────────────────────────────────────
    if skip_eda:
        print("\n[EDA] Skipped (--skip-eda flag set).")
    else:
        print("\n[EDA] Running Exploratory Data Analysis on cleaned output...")
        try:
            from scripts.data_processing.eda import run_eda   # package import (main.py)
        except ModuleNotFoundError:
            from eda import run_eda                            # script import (direct run)
        run_eda(df_clean, BIG_DATA_OUTPUT_DIR / "eda")

    spark.stop()


# ── CLI ──────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="OpenSky PySpark processing pipeline."
    )

    group = parser.add_mutually_exclusive_group()
    group.add_argument(
        "--sample",
        type=int,
        default=None,
        help="Use a local sample file of N rows (e.g. --sample 5000).",
    )
    group.add_argument(
        "--url",
        type=str,
        default=None,
        help="Download and process an Avro file from a URL "
             "(e.g. --url https://openskys22734.blob.core.windows.net/opensky-data/sample_300000.avro).",
    )
    parser.add_argument(
        "--skip-eda",
        action="store_true",
        default=False,
        help="Skip the EDA step (faster for large samples).",
    )
    args = parser.parse_args()

    if args.url:
        source = args.url
    elif args.sample:
        source = BIG_DATA_SOURCE_DIR / f"sample_{args.sample}.avro"
        if not source.exists():
            sys.exit(f"ERROR: Sample not found: {source}. Place the Avro file in data_big_data_processing/source/.")
    else:
        # Default: 300k sample in the Task 04 source folder
        source = BIG_DATA_SOURCE_DIR / "sample_300000.avro"
        if not source.exists():
            sys.exit(f"ERROR: Default sample not found: {source}. Place sample_300000.avro in data_big_data_processing/source/.")

    BIG_DATA_OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    run_pipeline(source, BIG_DATA_OUTPUT_DIR, skip_eda=args.skip_eda)
