"""
Generate a small human-readable CSV showing what the decoded data looks like.
Loads 15 rows from the sample Avro, decodes rawMessage via pyModeS,
and saves the result to data_examples/decoded_sample_15rows.csv.

Usage:
    python scripts/generate_decoded_sample.py
"""

import sys
from pathlib import Path

sys.path.append(str(Path(__file__).resolve().parent))  # adds scripts/ to path

from data_validation.validate import load_sample, decode_raw_messages
from config import DEFAULT_SAMPLE_SIZE, EXAMPLES_DIR

ROWS = 15

if __name__ == "__main__":
    print(f"Loading {ROWS} rows from sample...\n")
    df = load_sample(size=DEFAULT_SAMPLE_SIZE, n_rows=ROWS)
    df_decoded = decode_raw_messages(df)

    output = EXAMPLES_DIR / "decoded_sample_15rows.csv"
    df_decoded.to_csv(output, index=False)
    print(f"✓ Saved {len(df_decoded)} decoded rows → {output}")
