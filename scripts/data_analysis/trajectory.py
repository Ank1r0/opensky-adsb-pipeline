import sys
from pathlib import Path
from collections import defaultdict

import fastavro
import pandas as pd
import pyModeS as pms
from tqdm import tqdm

sys.path.append(str(Path(__file__).resolve().parents[1]))  # adds scripts/ to path
from config import (
    AVRO_PATH,
    DEFAULT_SAMPLE_SIZE,
    TRAJECTORIES_DIR,
    get_sample_path,
)

# Central Europe reference point for CPR position decoding.
# CPR needs an anchor — any known point near the aircraft area works.
# Jan 2017 OpenSky data is primarily European airspace.
LAT_REF = 48.0
LON_REF = 8.0

# Only these DF values carry airborne position data
POSITION_DF = {17, 18}
# TypeCode 9-18 = airborne position (barometric altitude)
POSITION_TC = set(range(9, 19))


def stream_position_messages(source: Path, max_records: int = None) -> list[dict]:
    """
    Stream through the avro file record by record.
    Decode rawMessage on the fly and keep only DF17/18 airborne position records.
    Never loads the full file into memory.

    Args:
        source:      Path to .avro file (sample or full)
        max_records: Stop after this many records scanned. None = no limit.
    """
    kept = []
    scanned = 0

    print(f"Streaming: {source.name}")

    with open(source, "rb") as f:
        reader = fastavro.reader(f)

        with tqdm(desc="Scanning", unit="rec", total=max_records) as bar:
            for record in reader:
                if max_records and scanned >= max_records:
                    break

                raw = record.get("rawMessage", "")
                try:
                    df_val = pms.df(raw)
                    if df_val not in POSITION_DF:
                        scanned += 1
                        bar.update(1)
                        continue

                    tc = pms.adsb.typecode(raw)
                    if tc not in POSITION_TC:
                        scanned += 1
                        bar.update(1)
                        continue

                    kept.append(
                        {
                            "icao": pms.icao(raw),
                            "time": record["timeAtServer"],
                            "raw": raw,
                            "alt_ft": pms.adsb.altitude(raw),
                            "odd_flag": pms.adsb.oe_flag(raw),  # 0=even, 1=odd
                        }
                    )

                except Exception:
                    pass  # malformed message — skip silently

                scanned += 1
                bar.update(1)

    print(f"✓ Scanned {scanned:,} records → kept {len(kept):,} position messages\n")
    return kept


def decode_positions(messages: list[dict]) -> dict:
    """
    Group messages by ICAO, pair consecutive even/odd CPR frames,
    and decode each pair into a (time, lat, lon, alt_ft) point.

    Returns:
        dict of ICAO -> list of (time, lat, lon, alt_ft)
        Only aircraft with at least 2 decoded points are included.
    """
    # Group by aircraft
    by_icao = defaultdict(list)
    for msg in messages:
        by_icao[msg["icao"]].append(msg)

    trajectories = {}

    for icao, msgs in tqdm(
        by_icao.items(), desc="Decoding CPR positions", unit="aircraft"
    ):
        msgs.sort(key=lambda x: x["time"])

        points = []
        even_msg = odd_msg = None
        even_t = odd_t = None

        for m in msgs:
            # Store latest even and odd frames separately
            if m["odd_flag"] == 0:
                even_msg, even_t = m["raw"], m["time"]
            else:
                odd_msg, odd_t = m["raw"], m["time"]

            # Once we have both, decode the position
            if even_msg and odd_msg:
                try:
                    pos = pms.adsb.position(
                        even_msg,
                        odd_msg,
                        even_t,
                        odd_t,
                        lat_ref=LAT_REF,
                        lon_ref=LON_REF,
                    )
                    if pos:
                        lat, lon = pos
                        t = max(even_t, odd_t)  # timestamp of the newer message
                        points.append((t, lat, lon, m["alt_ft"]))
                except Exception:
                    pass

        if len(points) >= 2:
            trajectories[icao] = points

    return trajectories


def save_trajectories(trajectories: dict, output_path: Path) -> None:
    """Flatten all trajectory points and save to CSV."""
    rows = []
    for icao, points in trajectories.items():
        for t, lat, lon, alt in points:
            rows.append(
                {"icao": icao, "time": t, "lat": lat, "lon": lon, "alt_ft": alt}
            )

    df = pd.DataFrame(rows).sort_values(["icao", "time"])
    output_path.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(output_path, index=False)
    print(
        f"✓ Saved {len(df):,} points for {len(trajectories):,} aircraft → {output_path}"
    )


def print_summary(trajectories: dict) -> None:
    """Print a short summary of reconstructed trajectories."""
    counts = [len(pts) for pts in trajectories.values()]

    print(f"\n{'='*50}")
    print(f"  TRAJECTORY SUMMARY")
    print(f"{'='*50}")
    print(f"  Aircraft reconstructed : {len(trajectories):,}")

    if counts:
        print(
            f"  Points per aircraft    : min={min(counts)}, max={max(counts)}, avg={sum(counts)//len(counts)}"
        )
        print(f"  Total position points  : {sum(counts):,}")

        print(f"\n  Top 10 aircraft by point count:")
        top = sorted(trajectories.items(), key=lambda x: len(x[1]), reverse=True)[:10]
        for icao, pts in top:
            print(f"    {icao.upper():<10} {len(pts):>5} points")

    print(f"{'='*50}\n")


def run_trajectory(use_full: bool = False, max_records: int = None) -> None:
    """
    Full trajectory pipeline: stream → filter → decode → save.

    Args:
        use_full:    True  = use the full 7.8 GB avro (slow, complete results)
                     False = use the sample avro     (fast, for testing)
        max_records: Scan at most this many records. None = no limit.
                     Useful for a quick sanity check: max_records=50_000
    """
    if use_full:
        source = AVRO_PATH
        out_file = "trajectories_full.csv"
    else:
        source = get_sample_path(DEFAULT_SAMPLE_SIZE)
        out_file = f"trajectories_sample_{DEFAULT_SAMPLE_SIZE}.csv"

    output_path = TRAJECTORIES_DIR / out_file

    if not source.exists():
        raise FileNotFoundError(f"Source not found: {source}. Run acquire.py first.")

    print(f"=== Trajectory Reconstruction ===")
    print(f"Source      : {source.name}")
    print(f"Output      : {output_path}")
    print(f"Max records : {max_records or 'unlimited'}\n")

    messages = stream_position_messages(source, max_records=max_records)

    if not messages:
        print("No position messages found. Try a larger sample or the full dataset.")
        return

    trajectories = decode_positions(messages)
    print_summary(trajectories)
    save_trajectories(trajectories, output_path)


if __name__ == "__main__":
    # ── Quick test on sample (fast) ──────────────────────────────
    # run_trajectory(use_full=False, max_records=None)
    run_trajectory(use_full=True, max_records=1_000_000)
    # ── Full dataset (slow, ~minutes) ────────────────────────────
    # run_trajectory(use_full=True, max_records=None)

    # ── Sanity check on first 50k records of full avro ───────────
    # run_trajectory(use_full=True, max_records=50_000)
