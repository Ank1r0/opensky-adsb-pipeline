# main.py  (at s22734/ root)
#
# End-to-end orchestrator for the OpenSky ADS-B project (Tasks 02-12).
#
# This script runs the full BATCH pipeline in dependency order. Each step
# corresponds to a documented task in documentation/taskNN_*.md:
#
#   Step 1  Data acquisition          Task 02   scripts/data_acquisition
#   Step 2  Data validation           Task 02   scripts/data_validation
#   Step 3  Trajectory reconstruction Task 03   scripts/data_analysis
#   Step 4  PySpark cleaning pipeline Task 04   scripts/data_processing/pipeline
#   Step 5  Exploratory data analysis Task 04   scripts/data_processing/eda
#   Step 6  Spark SQL analytics       Task 05   scripts/data_processing/sql_pipeline
#   Step 7  Feature engineering + PCA Task 06   scripts/feature_engineering
#   Step 8  K-Means clustering        Task 07   scripts/clustering/pipeline
#   Step 9  SVD recommender           Task 08   scripts/recommendation
#   Step 10 Stream ML model training  Task 10   scripts/streaming/train_stream_model
#   Step 11 Graph mining (PageRank)   Task 11   scripts/graph/graph_mining
#   Step 12 Dashboard SQLite build    Task 12   scripts/dashboard/build_sqlite
#
# Tasks 09 (Kafka stream processing), 10 (Spark structured streaming) and the
# Metabase dashboard server in Task 12 require external services (a running
# Kafka broker and Metabase, both via Docker) and therefore cannot run inside
# this single batch process. Their exact run commands are printed at the end
# under "Phase B — Services".
#
# Usage:
#   python main.py            # run the full batch pipeline (Steps 1-12)
#   python main.py --quick    # skip the heaviest steps (4, 6, 8, 11) for a fast smoke test

import os
import sys
import time
import warnings
from pathlib import Path

# Force UTF-8 stdout/stderr so Unicode glyphs (✓, →, etc.) in step output do
# not crash on Windows when the console or a redirect uses cp1252.
for _stream in (sys.stdout, sys.stderr):
    try:
        _stream.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass

# Silence PySpark's Arrow-conversion deprecation noise (harmless library-level
# Pandas4Warning emitted during DataFrame <-> pandas conversion in the EDA /
# SQL steps). The warning originates in a pandas frame, so we match it by
# message text rather than module. Keeps the console readable for demos.
warnings.filterwarnings("ignore", message=r".*copy keyword is deprecated.*")
warnings.filterwarnings("ignore", category=DeprecationWarning)
warnings.filterwarnings("ignore", category=FutureWarning)
# Propagate the same filters to PySpark's Python worker subprocesses.
os.environ.setdefault("PYTHONWARNINGS", "ignore::DeprecationWarning,ignore::FutureWarning")

sys.path.append(str(Path(__file__).resolve() / "scripts"))

from scripts.config import (
    get_sample_path,
    TRAJECTORIES_DIR,
    BIG_DATA_OUTPUT_DIR,
)

DEFAULT_VALUE = 300_000
QUICK = "--quick" in sys.argv

# Where the cleaned dataset lands; every downstream task reads from here.
CLEANED_PARQUET = BIG_DATA_OUTPUT_DIR / "cleaned.parquet"

# Track per-step outcomes so one failure does not hide the rest of the run.
_results: list[tuple[str, str]] = []


def _step(label: str, fn) -> None:
    """Run a pipeline step, timing it and recording success/failure."""
    print(f"\n--- {label} ---")
    start = time.time()
    try:
        fn()
        elapsed = time.time() - start
        print(f"    [OK] {label} ({elapsed:.1f}s)")
        _results.append((label, "OK"))
    except Exception as exc:  # noqa: BLE001 — orchestrator keeps going
        elapsed = time.time() - start
        print(f"    [FAILED] {label} ({elapsed:.1f}s): {exc}")
        _results.append((label, f"FAILED: {exc}"))


# ── Step implementations ────────────────────────────────────────────────────

def step1_acquire() -> None:
    from scripts.azure_storage.sync import ensure_bz2_available
    from scripts.data_acquisition.acquire import (
        check_and_extract,
        check_and_create_sample,
    )
    ensure_bz2_available()
    check_and_extract()
    check_and_create_sample(DEFAULT_VALUE)


def step2_validate() -> None:
    from scripts.data_validation.validate import run_validation
    run_validation(DEFAULT_VALUE)


def step3_trajectories() -> None:
    from scripts.data_analysis.trajectory import (
        stream_position_messages,
        decode_positions,
        save_trajectories,
        print_summary,
    )
    sample_path = get_sample_path(DEFAULT_VALUE)
    output_csv = TRAJECTORIES_DIR / f"trajectories_sample_{DEFAULT_VALUE}.csv"

    messages = stream_position_messages(sample_path)
    if messages:
        trajectories = decode_positions(messages)
        print_summary(trajectories)
        save_trajectories(trajectories, output_csv)
    else:
        print("No position messages found — skipping trajectory output.")


def step4_clean() -> None:
    # Writes BIG_DATA_OUTPUT_DIR/cleaned.parquet — the input for Steps 5-11.
    from scripts.data_processing.pipeline import run_pipeline
    sample_path = get_sample_path(DEFAULT_VALUE)
    run_pipeline(sample_path, BIG_DATA_OUTPUT_DIR, skip_eda=True)


def step5_eda() -> None:
    from scripts.data_processing.eda import run_eda
    run_eda(CLEANED_PARQUET, BIG_DATA_OUTPUT_DIR / "eda")


def step6_sql_analytics() -> None:
    from scripts.data_processing.sql_pipeline import run_sql_pipeline
    run_sql_pipeline()


def step7_feature_engineering() -> None:
    from scripts.feature_engineering.pipeline import run as run_features
    run_features()


def step8_clustering() -> None:
    # K-Means clustering on the Task 06 feature matrix (elbow method + profiles).
    from scripts.clustering.pipeline import run as run_clustering
    run_clustering()


def step9_recommendation() -> None:
    # SVD region -> sensor recommender.
    from scripts.recommendation.pipeline import run as run_reco
    run_reco()


def step10_train_stream_model() -> None:
    # Trains the K-Means inference model consumed by the Task 10 streaming job.
    from scripts.streaming.train_stream_model import main as train_model
    train_model()


def step11_graph_mining() -> None:
    from scripts.graph.graph_mining import run as run_graph
    run_graph()


def step12_dashboard_db() -> None:
    from scripts.dashboard.build_sqlite import main as build_db
    build_db()


# ── Orchestration ───────────────────────────────────────────────────────────

def main() -> None:
    print("=== OpenSky ADS-B — End-to-End Batch Pipeline (Tasks 02-12) ===")
    if QUICK:
        print("    (--quick: skipping Steps 4, 6, 8, 11 — heavy Spark / clustering stages)")

    # Phase A — batch pipeline (pure Python, runs inline)
    _step("Step 1: Data Acquisition (Task 02)",            step1_acquire)
    _step("Step 2: Data Validation (Task 02)",             step2_validate)
    _step("Step 3: Trajectory Reconstruction (Task 03)",   step3_trajectories)
    if not QUICK:
        _step("Step 4: PySpark Cleaning Pipeline (Task 04)", step4_clean)
    _step("Step 5: Exploratory Data Analysis (Task 04)",   step5_eda)
    if not QUICK:
        _step("Step 6: Spark SQL Analytics (Task 05)",     step6_sql_analytics)
    _step("Step 7: Feature Engineering + PCA (Task 06)",   step7_feature_engineering)
    if not QUICK:
        _step("Step 8: K-Means Clustering (Task 07)",      step8_clustering)
    _step("Step 9: SVD Recommender (Task 08)",             step9_recommendation)
    _step("Step 10: Stream ML Model Training (Task 10)",   step10_train_stream_model)
    if not QUICK:
        _step("Step 11: Graph Mining / PageRank (Task 11)", step11_graph_mining)
    _step("Step 12: Dashboard SQLite Build (Task 12)",     step12_dashboard_db)

    # ── Summary ──────────────────────────────────────────────────────────────
    print("\n=== Batch Pipeline Summary ===")
    for label, status in _results:
        mark = "OK " if status == "OK" else "XX "
        print(f"  [{mark}] {label}  ->  {status}")

    failed = [r for r in _results if r[1] != "OK"]
    print(f"\n  {len(_results) - len(failed)}/{len(_results)} steps succeeded.")

    # ── Phase B — services that need Docker / Kafka (run manually) ───────────
    print("\n=== Phase B — Services (run manually; require Docker) ===")
    print("""
  These tasks depend on external services and are NOT run by this script:

  Task 09/10 — Kafka stream processing & Spark streaming analytics
    1. docker compose up -d kafka
    2. python scripts/streaming/spark_streaming.py     # start consumer first
    3. python scripts/streaming/producer.py            # then the producer
       (Task 09 alternative consumer: python scripts/streaming/consumer.py)

  Task 12 — Metabase BI dashboard
    1. python scripts/dashboard/build_sqlite.py        # (also Step 11 above)
    2. docker compose up -d metabase
    3. Open http://localhost:3000  ->  add SQLite DB at /data/adsb_dashboard.sqlite
       (full chart-build steps in documentation/task12_visualization_bi.md)
""")

    print("=== Pipeline Complete ===")
    # Non-zero exit if any batch step failed, so CI / graders can detect it.
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
