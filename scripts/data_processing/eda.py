"""
eda.py
Exploratory Data Analysis on the cleaned OpenSky Parquet output.

Reads the Parquet file produced by pipeline.py and generates:
  • Missing-value report
  • Summary statistics
  • Four distribution plots (Altitude, Speed, DF, missing-value %)
  • Pearson correlation matrix heatmap

All plots are saved to data_examples/eda/ (EDA_DIR from config).

Uses pandas + pyarrow for reading — no Spark/Hadoop/winutils required.

Usage:
    python scripts/data_processing/eda.py
    python scripts/data_processing/eda.py --parquet data/cleaned/cleaned.parquet

Requires:
    pip install pandas pyarrow matplotlib
"""

import argparse
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")            # non-interactive backend — safe on Windows/CI
import matplotlib.pyplot as plt
import pandas as pd

sys.path.append(str(Path(__file__).resolve().parents[1]))  # adds scripts/ to path
from config import PARQUET_DIR, EDA_DIR


# ── Default Parquet file path ─────────────────────────────────────────────────

DEFAULT_PARQUET = PARQUET_DIR / "cleaned.parquet"


# ── EDA section functions ─────────────────────────────────────────────────────


def section_missing(df: pd.DataFrame) -> dict:
    """
    Print missing-value and duplicate report.

    Returns:
        Dict of {col: (count, pct)} for columns that have any nulls.
    """
    total = len(df)
    print("\n[1/4] Missing Values & Duplicates")
    print(f"  {'Column':<25} {'Missing':>10}  {'%':>6}")
    print("  " + "-" * 46)

    missing = {}
    for col in sorted(df.columns):
        n = int(df[col].isna().sum())
        if n > 0:
            pct = n / total * 100
            missing[col] = (n, pct)
            print(f"  {col:<25} {n:>10,}  {pct:>5.1f}%")
    if not missing:
        print("  (no missing values)")

    # Sort by count descending for the bar chart later
    missing = dict(sorted(missing.items(), key=lambda x: x[1][0], reverse=True))

    full_dupes      = int(df.duplicated().sum())
    icao_time_dupes = int(df.duplicated(subset=["ICAO", "timeAtServer"]).sum()) \
        if {"ICAO", "timeAtServer"}.issubset(df.columns) else 0

    print(f"\n  Full-row duplicates            : {full_dupes:,}")
    print(f"  ICAO + timeAtServer duplicates : {icao_time_dupes:,}")
    return missing


def section_summary(df: pd.DataFrame) -> None:
    """Print summary statistics for numeric columns and categorical distributions."""
    print("\n[2/4] Summary Statistics")

    numeric_cols = [
        "sensorLatitude", "sensorLongitude", "sensorAltitude",
        "timeAtServer", "RSSIPacket",
        "Altitude_ft", "Speed_kt", "Heading_deg", "VertRate_fpm",
    ]
    existing = [c for c in numeric_cols if c in df.columns]
    print(f"  Numeric columns analysed: {existing}\n")
    print(df[existing].describe().to_string())

    if "sensorType" in df.columns:
        print("\n  sensorType distribution:")
        print(df["sensorType"].value_counts().to_string())

    if "DF" in df.columns:
        print("\n  DF (Downlink Format) distribution:")
        print(df["DF"].value_counts().sort_index().to_string())


def section_distributions(
    df: pd.DataFrame, out_dir: Path, missing: dict
) -> None:
    """Save a 2×2 distribution figure to out_dir."""
    print("\n[3/4] Distribution Visualisations")

    fig, axes = plt.subplots(2, 2, figsize=(14, 10))
    fig.suptitle(
        "OpenSky ADS-B — Distribution Analysis (cleaned sample)",
        fontsize=13, fontweight="bold",
    )

    # ── Altitude ─────────────────────────────────────────────────────────────
    if "Altitude_ft" in df.columns:
        alt_data = df["Altitude_ft"].dropna()
        axes[0, 0].hist(alt_data, bins=60, color="steelblue", edgecolor="none")
        axes[0, 0].set_title("Altitude Distribution")
        axes[0, 0].set_xlabel("Altitude (ft)")
        axes[0, 0].set_ylabel("Count")
    else:
        axes[0, 0].text(0.5, 0.5, "Altitude_ft not present",
                        ha="center", va="center", transform=axes[0, 0].transAxes)

    # ── Speed ────────────────────────────────────────────────────────────────
    if "Speed_kt" in df.columns:
        spd_data = df["Speed_kt"].dropna()
        axes[0, 1].hist(spd_data, bins=60, color="coral", edgecolor="none")
        axes[0, 1].set_title("Ground Speed Distribution")
        axes[0, 1].set_xlabel("Speed (kt)")
        axes[0, 1].set_ylabel("Count")
    else:
        axes[0, 1].text(0.5, 0.5, "Speed_kt not present",
                        ha="center", va="center", transform=axes[0, 1].transAxes)

    # ── DF distribution (bar chart) ───────────────────────────────────────────
    if "DF" in df.columns:
        df_dist = df["DF"].value_counts().sort_index()
        axes[1, 0].bar(
            df_dist.index.astype(str), df_dist.values,
            color="seagreen", edgecolor="black",
        )
        axes[1, 0].set_title("Downlink Format (DF) Distribution")
        axes[1, 0].set_xlabel("DF value")
        axes[1, 0].set_ylabel("Count")
        axes[1, 0].tick_params(axis="x", rotation=45)
    else:
        axes[1, 0].text(0.5, 0.5, "DF column not present",
                        ha="center", va="center", transform=axes[1, 0].transAxes)

    # ── Missing values % (bar chart) ─────────────────────────────────────────
    if missing:
        cols = list(missing.keys())
        pcts = [v[1] for v in missing.values()]
        axes[1, 1].barh(cols, pcts, color="mediumpurple")
        axes[1, 1].set_title("Missing Values (%) per Column")
        axes[1, 1].set_xlabel("Missing (%)")
        axes[1, 1].axvline(x=50, color="red", linestyle="--",
                           alpha=0.5, label="50 %")
        axes[1, 1].legend()
    else:
        axes[1, 1].text(0.5, 0.5, "No missing values",
                        ha="center", va="center", transform=axes[1, 1].transAxes)

    plt.tight_layout()
    out_path = out_dir / "distributions.png"
    plt.savefig(out_path, dpi=150, bbox_inches="tight")
    plt.close(fig)
    print(f"  ✓ Saved → {out_path}")


def section_correlation(df: pd.DataFrame, out_dir: Path) -> None:
    """Compute Pearson correlation matrix and save heatmap to out_dir."""
    print("\n[4/4] Pearson Correlation Matrix")

    corr_cols = [
        "sensorLatitude", "sensorLongitude", "sensorAltitude",
        "RSSIPacket", "Altitude_ft", "Speed_kt", "Heading_deg", "VertRate_fpm",
    ]
    existing = [c for c in corr_cols if c in df.columns]

    corr_pd = df[existing].dropna().head(200_000)
    print(f"  Computing on {len(corr_pd):,} complete rows (method: Pearson)...")
    corr_matrix = corr_pd.corr(method="pearson")

    fig, ax = plt.subplots(figsize=(10, 8))
    im = ax.imshow(corr_matrix.values, cmap="RdBu_r", vmin=-1, vmax=1)

    ax.set_xticks(range(len(corr_matrix.columns)))
    ax.set_yticks(range(len(corr_matrix.columns)))
    ax.set_xticklabels(corr_matrix.columns, rotation=45, ha="right", fontsize=9)
    ax.set_yticklabels(corr_matrix.columns, fontsize=9)

    for i in range(len(corr_matrix)):
        for j in range(len(corr_matrix)):
            val   = corr_matrix.iloc[i, j]
            color = "white" if abs(val) > 0.6 else "black"
            ax.text(j, i, f"{val:.2f}", ha="center", va="center",
                    color=color, fontsize=8)

    plt.colorbar(im, label="Pearson r")
    ax.set_title(
        "Correlation Matrix — Numeric Columns (Pearson)\nOpenSky ADS-B cleaned sample",
        pad=15,
    )
    plt.tight_layout()
    out_path = out_dir / "correlation_matrix.png"
    plt.savefig(out_path, dpi=150, bbox_inches="tight")
    plt.close(fig)
    print(f"  ✓ Saved → {out_path}")

    print("\n  Notable correlations (|r| > 0.3):")
    print("  " + "-" * 55)
    found = False
    for i in range(len(corr_matrix)):
        for j in range(i + 1, len(corr_matrix)):
            val = corr_matrix.iloc[i, j]
            if abs(val) > 0.3:
                a = corr_matrix.index[i]
                b = corr_matrix.columns[j]
                print(f"  {a:<22} ↔  {b:<22} r = {val:.3f}")
                found = True
    if not found:
        print("  (no strong correlations found in this subset)")


# ── Main ─────────────────────────────────────────────────────────────────────


def run_eda(parquet_path: Path) -> None:
    """
    Full EDA pipeline.

    Args:
        parquet_path: Path to the cleaned Parquet file or directory produced
                      by pipeline.py (e.g. data/cleaned/cleaned.parquet).
    """
    # Accept either the file directly or the parent directory
    if parquet_path.is_dir():
        candidates = list(parquet_path.glob("*.parquet"))
        if not candidates:
            sys.exit(
                f"ERROR: No .parquet files found in {parquet_path}. "
                "Run pipeline.py first."
            )
        parquet_path = candidates[0]

    if not parquet_path.exists():
        sys.exit(
            f"ERROR: Parquet file not found at {parquet_path}. "
            "Run pipeline.py first."
        )

    print("=== EDA Pipeline ===\n")
    print(f"  Input  : {parquet_path}")
    print(f"  Output : {EDA_DIR}\n")

    EDA_DIR.mkdir(parents=True, exist_ok=True)

    print("  Reading Parquet via pandas/pyarrow...")
    df    = pd.read_parquet(parquet_path)
    total = len(df)
    print(f"  ✓ Loaded {total:,} rows, {len(df.columns)} columns\n")

    missing = section_missing(df)
    section_summary(df)
    section_distributions(df, EDA_DIR, missing)
    section_correlation(df, EDA_DIR)

    print("\n" + "=" * 50)
    print("  EDA COMPLETE")
    print("=" * 50)
    print(f"  Rows analysed : {total:,}")
    print(f"  Plots saved   : {EDA_DIR / 'distributions.png'}")
    print(f"                  {EDA_DIR / 'correlation_matrix.png'}")
    print("=" * 50)


# ── CLI ──────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="OpenSky EDA — distribution plots and correlation matrix."
    )
    parser.add_argument(
        "--parquet",
        type=Path,
        default=DEFAULT_PARQUET,
        help=f"Path to cleaned Parquet file or directory "
             f"(default: {DEFAULT_PARQUET}).",
    )
    args = parser.parse_args()
    run_eda(args.parquet)
