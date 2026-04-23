import pickle
import sys
from pathlib import Path
from typing import Callable, List, Tuple

import pandas as pd

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts.train_automl import clean_features, load_avro_dataframe, run_pipeline, split_data


DATA_EXAMPLES_DIR = REPO_ROOT / "data_examples"
SAMPLE_AVRO_PATH = DATA_EXAMPLES_DIR / "automl_verify_sample.avro"
TARGET_COL = "target_label"
TASK = "classification"


def _ensure_sample_avro(path: Path) -> None:
    if path.exists():
        return

    from fastavro import writer

    records = []
    for i in range(120):
        records.append(
            {
                "num_a": float(i % 17) if i % 11 else None,
                "num_b": float((i * 3) % 29),
                "cat_a": ["A", "B", "C", None][i % 4],
                "cat_b": ["x", "y", None][i % 3],
                "const_col": 1,
                "all_null_col": None,
                "target_label": 1 if i % 2 else 0,
            }
        )

    schema = {
        "doc": "AutoML verification sample",
        "name": "AutoMLVerifyRecord",
        "namespace": "verify.automl",
        "type": "record",
        "fields": [
            {"name": "num_a", "type": ["null", "double"], "default": None},
            {"name": "num_b", "type": "double"},
            {"name": "cat_a", "type": ["null", "string"], "default": None},
            {"name": "cat_b", "type": ["null", "string"], "default": None},
            {"name": "const_col", "type": "int"},
            {"name": "all_null_col", "type": ["null", "string"], "default": None},
            {"name": "target_label", "type": "int"},
        ],
    }

    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("wb") as f:
        writer(f, schema, records)


def _run_check(name: str, fn: Callable[[], Tuple[bool, str]]) -> bool:
    try:
        ok, details = fn()
    except Exception as exc:
        ok, details = False, f"{type(exc).__name__}: {exc}"
    status = "PASS" if ok else "FAIL"
    print(f"{status} - {name}: {details}")
    return ok


def main() -> None:
    _ensure_sample_avro(SAMPLE_AVRO_PATH)

    state = {
        "df": None,
        "clean_X": None,
        "split": None,
        "pipeline_result": None,
    }

    checks: List[Tuple[str, Callable[[], Tuple[bool, str]]]] = []

    def check_avro_non_empty() -> Tuple[bool, str]:
        df = load_avro_dataframe(SAMPLE_AVRO_PATH)
        state["df"] = df
        return (not df.empty, f"rows={len(df)}, cols={len(df.columns)}")

    checks.append(("Avro file loads and is non-empty", check_avro_non_empty))

    def check_target_exists() -> Tuple[bool, str]:
        df = state["df"]
        if df is None:
            return False, "dataset not loaded"
        return (TARGET_COL in df.columns, f"target_present={TARGET_COL in df.columns}")

    checks.append(("Target column exists", check_target_exists))

    def check_clean_features_non_empty() -> Tuple[bool, str]:
        df = state["df"]
        if df is None:
            return False, "dataset not loaded"
        clean_X = clean_features(df.drop(columns=[TARGET_COL]))
        state["clean_X"] = clean_X
        return (clean_X.shape[1] >= 1, f"remaining_feature_cols={clean_X.shape[1]}")

    checks.append(("clean_features keeps at least one feature column", check_clean_features_non_empty))

    def check_split_and_stratification() -> Tuple[bool, str]:
        df = state["df"]
        clean_X = state["clean_X"]
        if df is None or clean_X is None:
            return False, "dataset/features not ready"
        y = df[TARGET_COL]
        X_train, X_test, y_train, y_test = split_data(clean_X, y, task=TASK, random_state=42)
        state["split"] = (X_train, X_test, y_train, y_test)

        n = len(df)
        expected_test = int(round(n * 0.2))
        size_ok = abs(len(X_test) - expected_test) <= 1 and len(X_train) + len(X_test) == n

        train_ratio = y_train.mean()
        test_ratio = y_test.mean()
        strat_ok = abs(train_ratio - test_ratio) <= 0.1 and y_test.nunique() == y_train.nunique()

        return (
            size_ok and strat_ok,
            f"train={len(X_train)}, test={len(X_test)}, expected_test~={expected_test}, "
            f"train_pos_ratio={train_ratio:.3f}, test_pos_ratio={test_ratio:.3f}",
        )

    checks.append(("Train/test split is 80/20 and stratified for classification", check_split_and_stratification))

    def check_pipeline_end_to_end_and_outputs() -> Tuple[bool, str]:
        result = run_pipeline(
            data_path=SAMPLE_AVRO_PATH,
            target=TARGET_COL,
            task=TASK,
            time_budget=10,
        )
        state["pipeline_result"] = result

        predictions_path = result["predictions_path"]
        leaderboard_path = result["leaderboard_path"]
        model_path = result["model_path"]

        pred_df = pd.read_csv(predictions_path)
        preds_ok = (
            predictions_path.exists()
            and len(pred_df) <= 100
            and {"y_true", "y_pred"}.issubset(set(pred_df.columns))
        )

        leaderboard_df = pd.read_csv(leaderboard_path)
        required_cols = {"estimator", "best_validation_loss", "best_config_json", "wall_clock_time_s"}
        leaderboard_ok = leaderboard_path.exists() and required_cols.issubset(set(leaderboard_df.columns))

        with model_path.open("rb") as f:
            model_obj = pickle.load(f)
        model_ok = model_path.exists() and hasattr(model_obj, "predict")

        metrics = result["metrics"]
        primary = metrics.get("accuracy")
        metric_ok = isinstance(primary, float) and 0.0 <= primary <= 1.0

        ok = preds_ok and leaderboard_ok and model_ok and metric_ok
        return (
            ok,
            f"predictions_ok={preds_ok}, leaderboard_ok={leaderboard_ok}, model_ok={model_ok}, "
            f"primary_metric_ok={metric_ok}",
        )

    checks.append(("End-to-end run creates valid artifacts and sane primary metric", check_pipeline_end_to_end_and_outputs))

    passed = 0
    total = len(checks)
    for name, fn in checks:
        if _run_check(name, fn):
            passed += 1

    print(f"SUMMARY - passed {passed}/{total} checks")
    sys.exit(0 if passed == total else 1)


if __name__ == "__main__":
    main()
