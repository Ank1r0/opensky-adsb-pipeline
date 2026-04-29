"""
upload.py
Uploads the OpenSky dataset files to Azure Blob Storage (ADLS Gen2).

Uploads:
  - data/20170109_16_anonymized.avro.bz2  (compressed original, ~3.7 GB)
  - data/20170109_16_anonymized.avro      (extracted, ~21 GB)  [optional]

Usage:
    python scripts/azure_storage/upload.py
    python scripts/azure_storage/upload.py --bz2-only   # upload compressed only

Requires:
    pip install azure-storage-blob python-dotenv tqdm

Environment variables (in .env or set in shell):
    AZURE_STORAGE_CONNECTION_STRING
    AZURE_CONTAINER_NAME
"""

import argparse
import os
import sys
from pathlib import Path

from azure.storage.blob import BlobServiceClient
from dotenv import load_dotenv
from tqdm import tqdm

# ── paths ──────────────────────────────────────────────────────────────────────
ROOT = Path(__file__).resolve().parent.parent.parent  # s22734/
DATA_DIR = ROOT / "data"

FILES = {
    "bz2": DATA_DIR / "20170109_16_anonymized.avro.bz2",
    "avro": DATA_DIR / "20170109_16_anonymized.avro",
}

BLOB_NAMES = {
    "bz2": "raw/20170109_16_anonymized.avro.bz2",
    "avro": "raw/20170109_16_anonymized.avro",
}

# ── helpers ────────────────────────────────────────────────────────────────────


def _get_client() -> BlobServiceClient:
    load_dotenv()
    conn_str = os.getenv("AZURE_STORAGE_CONNECTION_STRING")
    if not conn_str:
        sys.exit(
            "ERROR: AZURE_STORAGE_CONNECTION_STRING not set.\n"
            "Copy .env.example to .env and fill in your key."
        )
    return BlobServiceClient.from_connection_string(conn_str)


class _ProgressReader:
    """Wraps a file object and updates a tqdm bar as data is read."""

    def __init__(self, file_obj, bar: tqdm) -> None:
        self._file = file_obj
        self._bar = bar

    def read(self, size: int = -1) -> bytes:
        data = self._file.read(size)
        self._bar.update(len(data))
        return data


def upload_file(
    client: BlobServiceClient, container: str, local_path: Path, blob_name: str
) -> None:
    """Upload a single file with a progress bar."""
    if not local_path.exists():
        print(f"  ⚠  Skipping {local_path.name} — file not found locally.")
        return

    file_size = local_path.stat().st_size
    blob_client = client.get_blob_client(container=container, blob=blob_name)

    # Skip if already uploaded and same size
    try:
        props = blob_client.get_blob_properties()
        if props.size == file_size:
            print(
                f"  ✓  {blob_name} already uploaded ({file_size / 1e9:.2f} GB), skipping."
            )
            return
    except Exception:
        pass  # blob does not exist yet

    print(f"  ↑  Uploading {local_path.name}  ({file_size / 1e9:.2f} GB) → {blob_name}")

    with open(local_path, "rb") as f:
        with tqdm(total=file_size, unit="B", unit_scale=True, unit_divisor=1024) as bar:
            blob_client.upload_blob(
                _ProgressReader(f, bar),
                overwrite=True,
                max_concurrency=4,
                length=file_size,
            )

    print(f"  ✓  Done: {blob_name}")


# ── pipeline entry point ───────────────────────────────────────────────────────


def run_azure_upload() -> None:
    """
    Called from main.py (Step 4).
    Checks whether both dataset files are already present in Azure and skips
    them if so. If AZURE_STORAGE_CONNECTION_STRING is not set, the step is
    skipped with a warning so the rest of the pipeline is unaffected.
    """
    load_dotenv()
    conn_str = os.getenv("AZURE_STORAGE_CONNECTION_STRING")
    if not conn_str:
        print("  ⚠  AZURE_STORAGE_CONNECTION_STRING not set — skipping Azure upload.")
        print(
            "     Copy .env.example to .env and fill in your key to enable this step."
        )
        return

    container = os.getenv("AZURE_CONTAINER_NAME", "opensky-data")
    client = BlobServiceClient.from_connection_string(conn_str)

    print(f"  Account  : openskys22734")
    print(f"  Container: {container}")
    print()

    for key in ["bz2", "avro"]:
        upload_file(client, container, FILES[key], BLOB_NAMES[key])


# ── main ───────────────────────────────────────────────────────────────────────


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Upload OpenSky dataset to Azure Blob Storage."
    )
    parser.add_argument(
        "--bz2-only",
        action="store_true",
        help="Upload compressed .bz2 only (skip .avro).",
    )
    args = parser.parse_args()

    load_dotenv()
    container = os.getenv("AZURE_CONTAINER_NAME", "opensky-data")
    client = _get_client()

    print("=== Azure Upload ===")
    print(f"  Account  : openskys22734")
    print(f"  Container: {container}")
    print()

    keys = ["bz2"] if args.bz2_only else ["bz2", "avro"]
    for key in keys:
        upload_file(client, container, FILES[key], BLOB_NAMES[key])

    print("\n=== Upload complete ===")


if __name__ == "__main__":
    main()
