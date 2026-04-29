"""
download.py
Downloads the OpenSky dataset files from Azure Blob Storage back to the local data/ folder.

Usage:
    python scripts/azure_storage/download.py
    python scripts/azure_storage/download.py --bz2-only   # download compressed only

Requires:
    pip install azure-storage-blob python-dotenv tqdm

Environment variables (in .env or set in shell):
    AZURE_STORAGE_SAS_TOKEN         read-only token (for evaluators / collaborators)
    AZURE_STORAGE_CONNECTION_STRING full access (account owner only)
    AZURE_CONTAINER_NAME            defaults to opensky-data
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

BLOB_NAMES = {
    "bz2": "raw/20170109_16_anonymized.avro.bz2",
    "avro": "raw/20170109_16_anonymized.avro",
}

LOCAL_PATHS = {
    "bz2": DATA_DIR / "20170109_16_anonymized.avro.bz2",
    "avro": DATA_DIR / "20170109_16_anonymized.avro",
}

CHUNK_SIZE = 4 * 1024 * 1024  # 4 MB


# ── helpers ────────────────────────────────────────────────────────────────────


ACCOUNT_URL = "https://openskys22734.blob.core.windows.net"


def _get_client() -> BlobServiceClient:
    load_dotenv()
    sas_token = os.getenv("AZURE_STORAGE_SAS_TOKEN")
    conn_str = os.getenv("AZURE_STORAGE_CONNECTION_STRING")

    if sas_token:
        return BlobServiceClient(account_url=ACCOUNT_URL, credential=sas_token)
    if conn_str:
        return BlobServiceClient.from_connection_string(conn_str)

    sys.exit(
        "ERROR: No Azure credentials found.\n"
        "Copy .env.example to .env — the SAS token is already pre-filled."
    )


def download_file(
    client: BlobServiceClient, container: str, blob_name: str, local_path: Path
) -> None:
    """Download a single blob with a progress bar."""
    blob_client = client.get_blob_client(container=container, blob=blob_name)

    try:
        props = blob_client.get_blob_properties()
        blob_size = props.size
    except Exception:
        print(f"  ⚠  Blob not found: {blob_name}")
        return

    # Skip if already downloaded and same size
    if local_path.exists() and local_path.stat().st_size == blob_size:
        print(
            f"  ✓  {local_path.name} already exists ({blob_size / 1e9:.2f} GB), skipping."
        )
        return

    local_path.parent.mkdir(parents=True, exist_ok=True)
    print(
        f"  ↓  Downloading {blob_name}  ({blob_size / 1e9:.2f} GB) → {local_path.name}"
    )

    stream = blob_client.download_blob(max_concurrency=4)
    with open(local_path, "wb") as f:
        with tqdm(total=blob_size, unit="B", unit_scale=True, unit_divisor=1024) as bar:
            for chunk in stream.chunks():
                f.write(chunk)
                bar.update(len(chunk))

    print(f"  ✓  Done: {local_path.name}")


# ── pipeline entry point ───────────────────────────────────────────────────────


def run_azure_download() -> None:
    """
    Called from main.py (Step 1).
    Downloads only the .bz2 from Azure — the pipeline extracts it locally,
    so the full .avro does not need to be downloaded.
    If the file already exists locally with the correct size, it is skipped.
    If AZURE_STORAGE_CONNECTION_STRING is not set, the step exits with an error.
    """
    load_dotenv()
    container = os.getenv("AZURE_CONTAINER_NAME", "opensky-data")
    client = _get_client()

    print(f"  Account  : openskys22734")
    print(f"  Container: {container}")
    print()

    download_file(client, container, BLOB_NAMES["bz2"], LOCAL_PATHS["bz2"])


# ── main ───────────────────────────────────────────────────────────────────────


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Download OpenSky dataset from Azure Blob Storage."
    )
    parser.add_argument(
        "--bz2-only",
        action="store_true",
        help="Download compressed .bz2 only (skip .avro).",
    )
    args = parser.parse_args()

    load_dotenv()
    container = os.getenv("AZURE_CONTAINER_NAME", "opensky-data")
    client = _get_client()

    print("=== Azure Download ===")
    print(f"  Account  : openskys22734")
    print(f"  Container: {container}")
    print()

    keys = ["bz2"] if args.bz2_only else ["bz2", "avro"]
    for key in keys:
        download_file(client, container, BLOB_NAMES[key], LOCAL_PATHS[key])

    print("\n=== Download complete ===")


if __name__ == "__main__":
    main()
