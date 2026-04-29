"""
config.py
This file is used to store the structure of the project with it's files.

WILL BE MODIFIED LATER.
"""

from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent  # scripts/s22734/
DATA_DIR = ROOT / "data"
EXAMPLES_DIR = ROOT / "data_examples"
TRAJECTORIES_DIR = ROOT / "data_examples" / "trajectories"
PARQUET_DIR = DATA_DIR / "cleaned"
EDA_DIR = ROOT / "data_examples" / "eda"

# ── Task 04 — Big Data Processing folders ────────────────────────────────────
BIG_DATA_DIR        = ROOT / "data_big_data_processing"
BIG_DATA_SOURCE_DIR = BIG_DATA_DIR / "source"   # input: raw Avro samples
BIG_DATA_OUTPUT_DIR  = EXAMPLES_DIR / "big_data_processing"          # output: cleaned Parquet + EDA plots
ANALYTICS_OUTPUT_DIR = EXAMPLES_DIR / "big_data_processing" / "analytics"  # Task 05: SQL query results

# ── Azure ADLS Gen2 paths (used by Databricks notebooks) ─────────────────────
ADLS_ACCOUNT = "openskys22734"
ADLS_CONTAINER = "opensky-data"
ADLS_BASE = f"abfss://{ADLS_CONTAINER}@{ADLS_ACCOUNT}.dfs.core.windows.net"
ADLS_RAW = f"{ADLS_BASE}/raw"
ADLS_PROCESSED = f"{ADLS_BASE}/processed"

DEFAULT_SAMPLE_SIZE = 5_000

BZ2_FILENAME = "20170109_16_anonymized.avro.bz2"
AVRO_FILENAME = "20170109_16_anonymized.avro"

BZ2_PATH = DATA_DIR / BZ2_FILENAME
AVRO_PATH = DATA_DIR / AVRO_FILENAME


def get_sample_path(size: int) -> Path:
    """Return the path for a sample file of a given size, e.g. sample_5000.avro"""
    return EXAMPLES_DIR / f"sample_{size}.avro"


URL = "https://s3.opensky-network.org/data-samples/raw/20170109_16_anonymized.avro.bz2"
