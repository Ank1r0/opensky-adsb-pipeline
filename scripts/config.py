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

DEFAULT_SAMPLE_SIZE = 5_000

BZ2_FILENAME = "20170109_16_anonymized.avro.bz2"
AVRO_FILENAME = "20170109_16_anonymized.avro"

BZ2_PATH = DATA_DIR / BZ2_FILENAME
AVRO_PATH = DATA_DIR / AVRO_FILENAME


def get_sample_path(size: int) -> Path:
    """Return the path for a sample file of a given size, e.g. sample_5000.avro"""
    return EXAMPLES_DIR / f"sample_{size}.avro"


URL = "https://s3.opensky-network.org/data-samples/raw/20170109_16_anonymized.avro.bz2"
