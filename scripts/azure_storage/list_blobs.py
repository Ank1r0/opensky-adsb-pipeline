"""
list_blobs.py
Lists all blobs in the Azure Blob Storage container and reports their sizes.
Used to verify that the dataset was uploaded correctly.

Usage:
    python scripts/azure_storage/list_blobs.py

Requires:
    pip install azure-storage-blob python-dotenv

Environment variables (in .env or set in shell):
    AZURE_STORAGE_CONNECTION_STRING
    AZURE_CONTAINER_NAME
"""

import os
import sys
from pathlib import Path

from azure.storage.blob import BlobServiceClient
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent.parent.parent   # s22734/


def main() -> None:
    load_dotenv(ROOT / ".env")

    conn_str = os.getenv("AZURE_STORAGE_CONNECTION_STRING")
    if not conn_str:
        sys.exit(
            "ERROR: AZURE_STORAGE_CONNECTION_STRING not set.\n"
            "Copy .env.example to .env and fill in your key."
        )

    container = os.getenv("AZURE_CONTAINER_NAME", "opensky-data")
    client = BlobServiceClient.from_connection_string(conn_str)
    container_client = client.get_container_client(container)

    print(f"=== Blobs in '{container}' ===\n")

    blobs = list(container_client.list_blobs())
    if not blobs:
        print("  (container is empty)")
        return

    total_bytes = 0
    for blob in blobs:
        size_gb = blob.size / 1e9
        print(f"  {blob.name:<55} {size_gb:>8.3f} GB")
        total_bytes += blob.size

    print(f"\n  Total: {len(blobs)} blob(s)  —  {total_bytes / 1e9:.3f} GB")


if __name__ == "__main__":
    main()
