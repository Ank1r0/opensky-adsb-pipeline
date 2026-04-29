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
from scripts.data_processing.pipeline import run_pipeline
from scripts.data_processing.eda import run_eda
from scripts.config import get_sample_path, TRAJECTORIES_DIR, PARQUET_DIR

DEFAULT_VALUE = 300_000

if __name__ == "__main__":
    print("=== Pipeline Start ===\n")

    # ── Step 1: Data Management ──────────────────────────────────────────────
    # Smart acquisition: disk → Azure Blob → OpenSky S3 (+ Azure sync)
    print("--- Step 1: Data Management ---")
    from scripts.azure_storage.sync import ensure_bz2_available
    ensure_bz2_available()
    check_and_extract()
    check_and_create_sample(DEFAULT_VALUE)

    # ── Step 2: Data Validation ──────────────────────────────────────────────
    print("\n--- Step 2: Data Validation ---")
    run_validation(DEFAULT_VALUE)

    # ── Step 3: Trajectory Reconstruction ───────────────────────────────────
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

    # ── Step 4: PySpark Processing Pipeline ─────────────────────────────────
    print("\n--- Step 4: PySpark Processing Pipeline ---")
    run_pipeline(sample_path, PARQUET_DIR)

    # ── Step 5: Exploratory Data Analysis ───────────────────────────────────
    print("\n--- Step 5: Exploratory Data Analysis ---")
    run_eda(PARQUET_DIR / "cleaned.parquet")

    print("\n=== Pipeline Complete ===")
