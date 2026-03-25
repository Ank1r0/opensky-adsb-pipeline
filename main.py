# main.py  (at s22734/ root)
import sys
from pathlib import Path

sys.path.append(str(Path(__file__).resolve() / "scripts"))

from scripts.data_acquisition.acquire import (
    check_and_extract,
    check_and_create_sample,
)
from scripts.data_validation.validate import run_validation
from scripts.data_analysis.trajectory import (
    stream_position_messages,
    decode_positions,
    save_trajectories,
    print_summary,
)
from scripts.config import get_sample_path, TRAJECTORIES_DIR
from scripts.azure_storage.upload import run_azure_upload
from scripts.azure_storage.download import run_azure_download

DEFAULT_VALUE = 100_000

if __name__ == "__main__":
    print("=== Pipeline Start ===\n")

    print("--- Step 1: Data Acquisition ---")
    run_azure_download()
    check_and_extract()
    check_and_create_sample(DEFAULT_VALUE)

    print("\n--- Step 2: Data Validation ---")
    run_validation(DEFAULT_VALUE)

    print("\n--- Step 3: Trajectory Reconstruction ---")
    sample_path = get_sample_path(DEFAULT_VALUE)
    output_csv = TRAJECTORIES_DIR / f"trajectories_sample_{DEFAULT_VALUE}.csv"

    messages = stream_position_messages(sample_path)
    if messages:
        trajectories = decode_positions(messages)
        print_summary(trajectories)
        save_trajectories(trajectories, output_csv)
    else:
        print("No position messages found — skipping trajectory output.")

    print("\n--- Step 4: Azure Storage Upload ---")
    run_azure_upload()

    print("\n=== Pipeline Complete ===")
