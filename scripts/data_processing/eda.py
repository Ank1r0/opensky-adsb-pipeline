"""
eda.py
Exploratory Data Analysis on the cleaned OpenSky ADS-B Spark DataFrame.

Generates three artefacts required by the task specification:
  1. Pearson correlation heatmap  → eda_dir/correlation_matrix.png
  2. Distribution plots           → eda_dir/distributions.png
  3. Missing values + duplicates  → eda_dir/missing_values.png

Designed to be called from pipeline.py while the Spark session is still alive:
    from eda import run_eda
    run_eda(df_clean, BIG_DATA_OUTPUT_DIR / "eda")

Can also be run as a standalone script against a saved Parquet file:
    python scripts/data_processing/eda.py --parquet data_big_data_processing/output/cleaned.parquet

Requires:
    pip install pandas pyarrow matplotlib seaborn pyspark
"""

import argparse
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")  # non-interactive backend — safe on Windows/CI
import matplotlib.pyplot as plt
import pandas as pd
import seaborn as sns

sys.path.append(str(Path(__file__).resolve().parents[1]))  # adds scripts/ to path
from config import BIG_DATA_OUTPUT_DIR

DEFAULT_PARQUET = BIG_DATA_OUTPUT_DIR / "cleaned.parquet"
EDA_DIR         = BIG_DATA_OUTPUT_DIR / "eda"


# ── EDA sections ─────────────────────────────────────────────────────────────


def section_correlation(df, eda_dir: Path) -> None:
    """
    EDA Condition 1 — Pearson Correlation Matrix.
    Auto-detects numeric columns from the Spark schema.
    Saves heatmap to eda_dir/correlation_matrix.png.
    """
    print("\nEDA Condition 1: Pearson Correlation Matrix")
    print("-" * 50)

    numeric_cols = [
        f.name for f in df.schema.fields
        if f.dataType.typeName() in ("double", "integer", "long", "float")
    ]
    print(f"  Numeric columns: {numeric_cols}")

    df_num_pd    = df.select(numeric_cols).limit(200_000).toPandas()
    corr_matrix  = df_num_pd.corr(method="pearson")

    print()
    print(corr_matrix.round(3).to_string())

    fig, ax = plt.subplots(figsize=(12, 9))
    sns.heatmap(
        corr_matrix, annot=True, fmt=".2f", cmap="coolwarm",
        center=0, square=True, linewidths=0.5, cbar_kws={"shrink": 0.8}, ax=ax,
    )
    ax.set_title(
        "Correlation Matrix (Pearson) — OpenSky ADS-B Sensor Data",
        fontsize=14, pad=20,
    )
    plt.tight_layout()
    out = eda_dir / "correlation_matrix.png"
    plt.savefig(out, dpi=150, bbox_inches="tight")
    plt.close(fig)
    print(f"  Saved -> {out}")

    print()
    print("  Notable correlations (|r| > 0.3):")
    cols  = corr_matrix.columns.tolist()
    found = False
    for i in range(len(cols)):
        for j in range(i + 1, len(cols)):
            v = corr_matrix.iloc[i, j]
            if abs(v) > 0.3:
                print(f"    {cols[i]} <-> {cols[j]}  r = {v:.3f}")
                found = True
    if not found:
        print("    No correlations above 0.3 found in numeric columns.")


def section_distributions(df, eda_dir: Path) -> None:
    """
    EDA Condition 2 — Summary Statistics and Distributions.
    Saves distribution plots to eda_dir/distributions.png.
    """
    print("\nEDA Condition 2: Summary Statistics and Distributions")
    print("-" * 50)

    numeric_cols = [
        f.name for f in df.schema.fields
        if f.dataType.typeName() in ("double", "integer", "long", "float")
    ]

    print("  Descriptive statistics (numeric columns):")
    print(df.select(numeric_cols).toPandas().describe().round(3).to_string())

    print()
    print("  sensorType value counts:")
    from pyspark.sql import functions as F
    print(df.groupBy("sensorType").count().orderBy(F.desc("count")).toPandas().to_string(index=False))

    key_cols  = ["timeAtSensor", "RSSIPacket", "sensorSerialNumber"]
    key_cols  = [c for c in key_cols if c in df.columns]
    pdf_plot  = df.select(key_cols).toPandas()

    fig, axes = plt.subplots(2, 2, figsize=(14, 10))
    axes      = axes.flatten()

    for idx, c in enumerate(key_cols):
        data = pdf_plot[c].dropna()
        axes[idx].hist(data, bins=50, edgecolor="black", alpha=0.7, color="steelblue")
        axes[idx].set_title(f"Distribution of {c}", fontsize=12, fontweight="bold")
        axes[idx].set_xlabel(c)
        axes[idx].set_ylabel("Frequency")
        axes[idx].grid(axis="y", alpha=0.3)
        stats_text = "Mean: {:.2f}\nMedian: {:.2f}\nStd: {:.2f}".format(
            data.mean(), data.median(), data.std()
        )
        axes[idx].text(
            0.02, 0.98, stats_text, transform=axes[idx].transAxes,
            va="top", bbox=dict(boxstyle="round", facecolor="wheat", alpha=0.5),
            fontsize=9,
        )

    fig.delaxes(axes[-1])
    plt.suptitle(
        "Distribution Analysis — OpenSky ADS-B Data",
        fontsize=14, fontweight="bold",
    )
    plt.tight_layout()
    out = eda_dir / "distributions.png"
    plt.savefig(out, dpi=150, bbox_inches="tight")
    plt.close(fig)
    print(f"\n  Saved -> {out}")


def section_missing(df, total_rows: int, eda_dir: Path) -> None:
    """
    EDA Condition 3 — Missing Values and Duplicates.
    Saves two-panel bar chart to eda_dir/missing_values.png.
    """
    from pyspark.sql.functions import col

    print("\nEDA Condition 3: Missing Values and Duplicates")
    print("-" * 50)

    missing_data = []
    for column in df.columns:
        null_count = df.filter(col(column).isNull()).count()
        pct        = null_count / total_rows * 100
        missing_data.append({
            "column":    column,
            "null_count": null_count,
            "null_pct":  round(pct, 2),
            "non_null":  total_rows - null_count,
        })

    missing_df = (
        pd.DataFrame(missing_data)
        .sort_values("null_count", ascending=False)
        .reset_index(drop=True)
    )
    print(missing_df.to_string(index=False))

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(16, 6))

    ax1.barh(missing_df["column"], missing_df["null_count"],
             color="coral", edgecolor="black")
    ax1.set_xlabel("Missing Count")
    ax1.set_title("Missing Values Count by Column", fontweight="bold")
    ax1.grid(axis="x", alpha=0.3)
    for i, v in enumerate(missing_df["null_count"]):
        if v > 0:
            ax1.text(v, i, f" {v}", va="center", fontsize=9)

    colors = [
        "red"    if x > 50 else
        "orange" if x > 20 else
        "yellow" if x > 0  else
        "green"
        for x in missing_df["null_pct"]
    ]
    ax2.barh(missing_df["column"], missing_df["null_pct"],
             color=colors, edgecolor="black")
    ax2.axvline(x=50, color="red", linestyle="--", alpha=0.5, label="50% threshold")
    ax2.set_xlabel("Missing (%)")
    ax2.set_title("Missing Values % by Column", fontweight="bold")
    ax2.legend()
    ax2.grid(axis="x", alpha=0.3)
    for i, v in enumerate(missing_df["null_pct"]):
        if v > 0:
            ax2.text(v, i, f" {v:.1f}%", va="center", fontsize=9)

    plt.tight_layout()
    out = eda_dir / "missing_values.png"
    plt.savefig(out, dpi=150, bbox_inches="tight")
    plt.close(fig)
    print(f"\n  Saved -> {out}")

    print()
    print("  Duplicate analysis:")
    distinct_records = df.distinct().count()
    duplicate_count  = total_rows - distinct_records
    print(f"    Total records     : {total_rows:,}")
    print(f"    Distinct records  : {distinct_records:,}")
    print(f"    Duplicates        : {duplicate_count:,} ({duplicate_count / total_rows * 100:.2f}%)")

    if "rawMessage" in df.columns:
        msg_distinct = df.select("rawMessage").distinct().count()
        msg_dupes    = total_rows - msg_distinct
        print(f"    Unique rawMessage : {msg_distinct:,}")
        print(f"    Repeated messages : {msg_dupes:,} ({msg_dupes / total_rows * 100:.2f}%)")
        print("    Note: same ADS-B broadcast received by multiple ground sensors — expected.")


# ── Public entry point ────────────────────────────────────────────────────────


def run_eda(df_or_path, eda_dir: Path = EDA_DIR) -> None:
    """
    Run the full EDA pipeline.

    Args:
        df_or_path: A PySpark DataFrame  OR  a Path to a cleaned Parquet file.
        eda_dir:    Directory where PNG plots are saved.
    """
    eda_dir.mkdir(parents=True, exist_ok=True)

    # ── Accept Parquet path (standalone CLI usage) ────────────────────────
    if isinstance(df_or_path, Path) or isinstance(df_or_path, str):
        parquet_path = Path(df_or_path)
        if parquet_path.is_dir():
            candidates = list(parquet_path.glob("*.parquet"))
            if not candidates:
                sys.exit(f"ERROR: No .parquet files found in {parquet_path}.")
            parquet_path = candidates[0]
        if not parquet_path.exists():
            sys.exit(f"ERROR: Parquet file not found at {parquet_path}. Run pipeline.py first.")

        print("=== EDA Pipeline ===")
        print(f"  Input  : {parquet_path}")
        print(f"  Output : {eda_dir}\n")
        print("  Loading via PySpark...")

        from pyspark.sql import SparkSession
        spark = (
            SparkSession.builder
            .appName("OpenSky EDA")
            .master("local[*]")
            .config("spark.driver.memory", "4g")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("ERROR")   # quiet JVM WARN chatter
        df         = spark.read.parquet(str(parquet_path))
        total_rows = df.count()
        print(f"  Loaded {total_rows:,} rows, {len(df.columns)} columns\n")

        section_correlation(df, eda_dir)
        section_distributions(df, eda_dir)
        section_missing(df, total_rows, eda_dir)
        spark.stop()

    # ── Accept live Spark DataFrame (called from pipeline.py) ─────────────
    else:
        df         = df_or_path
        total_rows = df.count()
        print(f"\n=== EDA Pipeline ===")
        print(f"  Rows   : {total_rows:,}")
        print(f"  Output : {eda_dir}\n")

        section_correlation(df, eda_dir)
        section_distributions(df, eda_dir)
        section_missing(df, total_rows, eda_dir)

    print()
    print("=" * 50)
    print("  EDA COMPLETE — all 3 conditions satisfied:")
    print("  1. Pearson correlation matrix  ->", eda_dir / "correlation_matrix.png")
    print("  2. Summary stats + distributions ->", eda_dir / "distributions.png")
    print("  3. Missing values + duplicates ->", eda_dir / "missing_values.png")
    print("=" * 50)


# ── CLI ──────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="OpenSky EDA — correlation matrix, distributions, missing values."
    )
    parser.add_argument(
        "--parquet",
        type=Path,
        default=DEFAULT_PARQUET,
        help=f"Path to cleaned Parquet file (default: {DEFAULT_PARQUET}).",
    )
    parser.add_argument(
        "--out",
        type=Path,
        default=EDA_DIR,
        help=f"Directory for output PNG files (default: {EDA_DIR}).",
    )
    args = parser.parse_args()
    run_eda(args.parquet, args.out)
