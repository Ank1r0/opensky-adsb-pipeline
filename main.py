# main.py  (at s22734/ root)
import sys
from pathlib import Path

sys.path.append(str(Path(__file__).resolve() / "scripts"))

from scripts.data_acquisition.acquire import (
    check_and_download,
    check_and_extract,
    check_and_create_sample,
)
from scripts.data_validation.validate import run_validation

DEFAULT_VALUE = 15_000

if __name__ == "__main__":
    print("=== Pipeline Start ===\n")

    print("--- Step 1: Data Acquisition ---")
    check_and_download()
    check_and_extract()
    check_and_create_sample(DEFAULT_VALUE)

    print("\n--- Step 2: Data Validation ---")
    run_validation(DEFAULT_VALUE)

    print("\n=== Pipeline Complete ===")
