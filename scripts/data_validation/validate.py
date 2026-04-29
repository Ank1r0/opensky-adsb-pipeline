import sys
from pathlib import Path
from collections import Counter

import fastavro
import pandas as pd
from tqdm import tqdm

sys.path.append(str(Path(__file__).resolve().parents[1]))  # adds scripts/ to path
from config import DEFAULT_SAMPLE_SIZE, get_sample_path
from decode import decode_message


def load_sample(size: int = DEFAULT_SAMPLE_SIZE, n_rows: int = None) -> pd.DataFrame:
    """
    Load the sample avro file into a DataFrame.

    Args:
        size:   Which sample file to load (e.g. 5000 → sample_5000.avro)
        n_rows: How many rows to actually read. None = all rows in the file.
    """
    sample_path = get_sample_path(size)

    if not sample_path.exists():
        raise FileNotFoundError(
            f"Sample file not found: {sample_path}. Run acquire.py first."
        )

    records = []
    limit = n_rows if n_rows is not None else size

    with open(sample_path, "rb") as f:
        reader = fastavro.reader(f)
        with tqdm(total=limit, desc="Loading sample", unit="rows") as bar:
            for i, record in enumerate(reader):
                if i >= limit:
                    break
                records.append(record)
                bar.update(1)

    df = pd.DataFrame(records)
    print(f"✓ Loaded {len(df):,} rows from {sample_path.name}\n")
    return df


def decode_raw_messages(df: pd.DataFrame) -> pd.DataFrame:
    """Decode the rawMessage column and join decoded fields back to the DataFrame."""
    print("Decoding raw messages...")

    with tqdm(total=len(df), desc="Decoding", unit="rows") as bar:

        def decode_with_progress(raw):
            bar.update(1)
            return decode_message(raw)

        decoded = df["rawMessage"].apply(
            lambda raw: pd.Series(decode_with_progress(raw))
        )

    df_decoded = df.drop(columns=["rawMessage"]).join(decoded)
    print(f"✓ Decoding complete\n")
    return df_decoded


def check_missing(df: pd.DataFrame) -> dict:
    """Report missing value counts and percentages per column."""
    total = len(df)
    missing = df.isnull().sum()
    result = {}
    for col in df.columns:
        count = int(missing[col])
        pct = count / total * 100
        result[col] = {"missing": count, "pct": pct}
    return result


def check_duplicates(df: pd.DataFrame) -> dict:
    """Check for full-row duplicates and rawMessage duplicates."""
    # rawMessage is already decoded out, so check on the original key columns
    full_dupes = int(df.duplicated().sum())
    icao_time_dupes = (
        int(df.duplicated(subset=["ICAO", "timeAtServer"]).sum())
        if "ICAO" in df.columns
        else 0
    )
    return {"full_row": full_dupes, "icao_and_time": icao_time_dupes}


def check_ranges(df: pd.DataFrame) -> dict:
    """Check that numeric fields fall within expected ranges."""
    issues = {}

    # Jan 9 2017 roughly spans unix 1483920000 – 1483963200
    if "timeAtServer" in df.columns:
        bad_ts = int(
            df["timeAtServer"].between(1_483_900_000, 1_484_000_000).eq(False).sum()
        )
        issues["timeAtServer_out_of_range"] = bad_ts

    if "sensorLatitude" in df.columns:
        bad_lat = int(df["sensorLatitude"].dropna().between(-90, 90).eq(False).sum())
        issues["sensorLatitude_invalid"] = bad_lat

    if "sensorLongitude" in df.columns:
        bad_lon = int(df["sensorLongitude"].dropna().between(-180, 180).eq(False).sum())
        issues["sensorLongitude_invalid"] = bad_lon

    return issues


def check_decode_quality(df: pd.DataFrame) -> dict:
    """Check decode success rate and DF value distribution."""
    total = len(df)
    decode_errors = (
        int(df["DecodeError"].notna().sum()) if "DecodeError" in df.columns else 0
    )
    success = total - decode_errors

    df_distribution = {}
    if "DF" in df.columns:
        counts = df["DF"].dropna().astype(int).value_counts().sort_index()
        df_distribution = {int(k): int(v) for k, v in counts.items()}

    return {
        "total": total,
        "decoded_ok": success,
        "decode_errors": decode_errors,
        "success_rate_pct": success / total * 100,
        "df_distribution": df_distribution,
    }


def print_report(missing: dict, duplicates: dict, ranges: dict, decode: dict) -> None:
    """Print a structured validation report."""
    print("=" * 50)
    print("         VALIDATION REPORT")
    print("=" * 50)

    print(f"\n[1] Missing Values  (total rows: {decode['total']:,})")
    for col, info in missing.items():
        if info["missing"] > 0:
            print(f"  {col:<25} {info['missing']:>6,}  ({info['pct']:.1f}%)")
        else:
            print(f"  {col:<25}     OK")

    print(f"\n[2] Duplicates")
    print(f"  Full-row duplicates       : {duplicates['full_row']}")
    print(f"  ICAO + timeAtServer dupes : {duplicates['icao_and_time']}")

    print(f"\n[3] Range Checks")
    if all(v == 0 for v in ranges.values()):
        print("  All values within expected ranges ✓")
    else:
        for key, count in ranges.items():
            status = "✓" if count == 0 else f"⚠ {count} violations"
            print(f"  {key:<35} : {status}")

    print(f"\n[4] Decode Quality")
    print(f"  Total rows        : {decode['total']:,}")
    print(
        f"  Decoded OK        : {decode['decoded_ok']:,}  ({decode['success_rate_pct']:.1f}%)"
    )
    print(f"  Decode errors     : {decode['decode_errors']:,}")
    print(f"  DF distribution   :")
    for df_val, count in decode["df_distribution"].items():
        pct = count / decode["total"] * 100
        print(f"    DF {df_val:<4} → {count:>6,}  ({pct:.1f}%)")

    print("\n" + "=" * 50)


def run_validation(sample_size: int = DEFAULT_SAMPLE_SIZE, n_rows: int = None) -> None:
    """Full validation pipeline on the sample file."""
    df_raw = load_sample(size=sample_size, n_rows=n_rows)
    df = decode_raw_messages(df_raw)

    missing = check_missing(df)
    duplicates = check_duplicates(df)
    ranges = check_ranges(df)
    decode = check_decode_quality(df)

    print_report(missing, duplicates, ranges, decode)


if __name__ == "__main__":
    print("=== Data Validation ===\n")

    # Change n_rows to None to validate the full sample
    run_validation(sample_size=DEFAULT_SAMPLE_SIZE, n_rows=None)
