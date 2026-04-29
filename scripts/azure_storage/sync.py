"""
sync.py
Smart data availability manager for the OpenSky pipeline.

Priority order for acquiring the .bz2 source file:
  1. Already on disk              → skip
  2. Available in Azure Blob      → download from Azure
  3. Not in Azure, creds present  → download from OpenSky S3, then upload to Azure
  4. No Azure creds at all        → download from OpenSky S3 (warn to configure .env)

Called from main.py Step 1.
"""

import os
import sys
from pathlib import Path

from dotenv import load_dotenv

sys.path.append(str(Path(__file__).resolve().parents[1]))  # adds scripts/ to path
from config import AVRO_PATH, BZ2_PATH

# Blob path for the .bz2 inside the Azure container
BLOB_NAME_BZ2 = "raw/20170109_16_anonymized.avro.bz2"


# ── internal helpers ────────────────────────────────────────────────────────────


def _blob_exists(client, container: str, blob_name: str) -> bool:
    blob_client = client.get_blob_client(container=container, blob=blob_name)
    try:
        blob_client.get_blob_properties()
        return True
    except Exception:
        return False


def _azure_client():
    """Return (BlobServiceClient, container_name) or (None, None) if not configured."""
    load_dotenv()
    conn_str = os.getenv("AZURE_STORAGE_CONNECTION_STRING")
    if not conn_str:
        return None, None
    try:
        from azure.storage.blob import BlobServiceClient
        client = BlobServiceClient.from_connection_string(conn_str)
        container = os.getenv("AZURE_CONTAINER_NAME", "opensky-data")
        return client, container
    except Exception as e:
        print(f"  ⚠  Azure client error: {e}")
        return None, None


def _download_from_azure(client, container: str) -> None:
    from tqdm import tqdm

    blob_client = client.get_blob_client(container=container, blob=BLOB_NAME_BZ2)
    props = blob_client.get_blob_properties()
    blob_size = props.size

    BZ2_PATH.parent.mkdir(parents=True, exist_ok=True)
    print(f"  ↓  Downloading from Azure Blob  ({blob_size / 1e9:.2f} GB) → {BZ2_PATH.name}")

    stream = blob_client.download_blob(max_concurrency=4)
    with open(BZ2_PATH, "wb") as f:
        with tqdm(total=blob_size, unit="B", unit_scale=True, unit_divisor=1024) as bar:
            for chunk in stream.chunks():
                f.write(chunk)
                bar.update(len(chunk))

    print(f"  ✓  Download complete → {BZ2_PATH.name}")


def _download_from_s3() -> None:
    """Download .bz2 from the original OpenSky S3 source."""
    import requests
    from tqdm import tqdm
    from config import URL

    print("  Checking OpenSky S3 source...")
    head = requests.head(URL, allow_redirects=True)
    head.raise_for_status()
    total_size = int(head.headers.get("Content-Length", 0))
    print(f"  File size: {total_size / 1e9:.2f} GB")

    BZ2_PATH.parent.mkdir(parents=True, exist_ok=True)
    print(f"  ↓  Downloading from OpenSky S3  ({total_size / 1e9:.2f} GB) → {BZ2_PATH.name}")

    response = requests.get(URL, stream=True)
    response.raise_for_status()

    with (
        open(BZ2_PATH, "wb") as f,
        tqdm(total=total_size, unit="B", unit_scale=True, unit_divisor=1024, desc="Downloading") as bar,
    ):
        for chunk in response.iter_content(chunk_size=1024 * 1024):
            f.write(chunk)
            bar.update(len(chunk))

    print(f"  ✓  Download complete → {BZ2_PATH.name}")


def _upload_to_azure(client, container: str) -> None:
    """Upload the local .bz2 to Azure Blob Storage."""
    from tqdm import tqdm
    from upload import upload_file
    print("  ↑  Syncing .bz2 to Azure Blob Storage...")
    upload_file(client, container, BZ2_PATH, BLOB_NAME_BZ2)


# ── public API ──────────────────────────────────────────────────────────────────


def ensure_bz2_available() -> None:
    """
    Guarantees the .bz2 file is present on disk before the pipeline continues.

    Decision tree:
      1. On disk                  → done
      2. In Azure Blob            → download from Azure
      3. Not in Azure, creds set  → download from S3, upload to Azure
      4. No Azure creds           → download from S3, warn to configure .env
    """
    # 1. Already on disk
    if BZ2_PATH.exists():
        print(f"  ✓  {BZ2_PATH.name} already on disk, skipping.")
        return

    # Also fine if .avro already extracted (no need to re-download)
    if AVRO_PATH.exists():
        print(f"  ✓  AVRO already on disk, skipping .bz2 acquisition.")
        return

    client, container = _azure_client()

    if client is not None:
        # 2. Check Azure Blob
        if _blob_exists(client, container, BLOB_NAME_BZ2):
            print(f"  ☁  Found in Azure Blob — downloading...")
            _download_from_azure(client, container)
        else:
            # 3. Not in blob — download from S3 and sync to Azure
            print(f"  ⚠  Not in Azure Blob. Downloading from OpenSky S3...")
            _download_from_s3()
            print(f"  ↑  Uploading to Azure Blob for future use...")
            _upload_to_azure(client, container)
    else:
        # 4. No Azure credentials
        print(
            "  ⚠  AZURE_STORAGE_CONNECTION_STRING not set.\n"
            "     Downloading from OpenSky S3 (original source).\n"
            "     Set up .env with Azure credentials to use Blob Storage."
        )
        _download_from_s3()
