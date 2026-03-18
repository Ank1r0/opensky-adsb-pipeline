import bz2
import sys
from pathlib import Path

import fastavro
import requests
from tqdm import tqdm

sys.path.append(str(Path(__file__).resolve().parents[1]))  # adds scripts/ to path
from config import (
    AVRO_PATH,
    BZ2_PATH,
    DATA_DIR,
    DEFAULT_SAMPLE_SIZE,
    EXAMPLES_DIR,
    URL,
    get_sample_path,
)


def check_and_download():
    """Download the .bz2 file if neither the .avro nor the .bz2 already exist."""
    if AVRO_PATH.exists():
        print("✓ AVRO already exists, skipping download.")
        return

    if BZ2_PATH.exists():
        print("✓ BZ2 already exists, skipping download.")
        return

    print("Checking URL...")
    head = requests.head(URL, allow_redirects=True)
    head.raise_for_status()
    total_size = int(head.headers.get("Content-Length", 0))
    print(f"  File size: {total_size / 1024 ** 3:.2f} GB")

    DATA_DIR.mkdir(parents=True, exist_ok=True)

    print("Downloading...")
    response = requests.get(URL, stream=True)
    response.raise_for_status()

    with (
        open(BZ2_PATH, "wb") as f,
        tqdm(
            total=total_size,
            unit="B",
            unit_scale=True,
            unit_divisor=1024,
            desc="Downloading",
        ) as bar,
    ):
        for chunk in response.iter_content(chunk_size=1024 * 1024):
            f.write(chunk)
            bar.update(len(chunk))

    print(f"✓ Download complete → {BZ2_PATH}")


def check_and_extract():
    """Decompress the .bz2 into a .avro file if the .avro does not exist yet."""
    if AVRO_PATH.exists():
        print("✓ AVRO already extracted, skipping.")
        return

    if not BZ2_PATH.exists():
        raise FileNotFoundError(f"BZ2 file not found: {BZ2_PATH}. Run download first.")

    bz2_size = BZ2_PATH.stat().st_size
    print("Extracting BZ2...")

    with (
        bz2.open(BZ2_PATH, "rb") as src,
        open(AVRO_PATH, "wb") as dst,
        tqdm(
            total=bz2_size,
            unit="B",
            unit_scale=True,
            unit_divisor=1024,
            desc="Extracting",
        ) as bar,
    ):
        while chunk := src.read(1024 * 1024):
            dst.write(chunk)
            bar.update(len(chunk))

    print(f"✓ Extraction complete → {AVRO_PATH}")


def check_and_create_sample(size: int = DEFAULT_SAMPLE_SIZE):
    """Read the first `size` records from the .avro and save them as sample_{size}.avro"""
    sample_path = get_sample_path(size)

    if sample_path.exists():
        print(f"✓ Sample sample_{size}.avro already exists, skipping.")
        return

    if not AVRO_PATH.exists():
        raise FileNotFoundError(f"AVRO file not found: {AVRO_PATH}. Run extract first.")

    EXAMPLES_DIR.mkdir(parents=True, exist_ok=True)

    print(f"Creating {size:,} row sample...")
    records = []

    with open(AVRO_PATH, "rb") as f:
        reader = fastavro.reader(f)
        schema = reader.writer_schema
        with tqdm(total=size, desc="Sampling", unit="rows") as bar:
            for i, record in enumerate(reader):
                if i >= size:
                    break
                records.append(record)
                bar.update(1)

    with open(sample_path, "wb") as out:
        fastavro.writer(out, schema, records)

    print(f"✓ Sample saved → {sample_path}")


if __name__ == "__main__":
    print("=== Data Acquisition ===\n")

    print("[1/3] Download")
    check_and_download()

    print("\n[2/3] Extract")
    check_and_extract()

    print("\n[3/3] Create sample")
    check_and_create_sample()

    print("\n=== Done ===")
