"""
How to run:
    pip install -r requirements.txt
    python scripts/train_automl.py --data data_examples/<your_file>.avro --target <target_column_name>
"""

import argparse
import json
import pickle
import random
from pathlib import Path
from typing import Dict, List, Optional

import numpy as np
import pandas as pd
from flaml import AutoML
from sklearn.metrics import accuracy_score, f1_score, mean_squared_error, r2_score
from sklearn.model_selection import train_test_split


SEED = 42


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Train a FLAML AutoML model from an Avro dataset.")
    parser.add_argument("--data", required=True, help="Path to input Avro file.")
    parser.add_argument("--target", required=True, help="Target column name.")
    parser.add_argument(
        "--time-budget",
        type=int,
        default=120,
        help="AutoML time budget in seconds (default: 120).",
    )
    parser.add_argument(
        "--task",
        required=True,
        choices=["classification", "regression"],
        help="Supervised task type.",
    )
    return parser.parse_args()


def set_seeds(seed: int = SEED) -> None:
    random.seed(seed)
    np.random.seed(seed)


def load_avro_dataframe(avro_path: Path) -> pd.DataFrame:
    try:
        from pandavro import from_avro  # type: ignore

        return from_avro(str(avro_path))
    except Exception as pandavro_error:
        try:
            from fastavro import reader  # type: ignore
        except Exception as fastavro_import_error:
            raise RuntimeError(
                "Failed to load Avro. pandavro failed and fastavro import also failed."
            ) from fastavro_import_error

        try:
            with avro_path.open("rb") as f:
                records = list(reader(f))
            return pd.DataFrame.from_records(records)
        except Exception as fastavro_error:
            raise RuntimeError(
                "Failed to load Avro with pandavro and fastavro fallback."
            ) from RuntimeError(f"pandavro error: {pandavro_error}; fastavro error: {fastavro_error}")


def clean_features(features: pd.DataFrame) -> pd.DataFrame:
    keep_columns: List[str] = []
    for col in features.columns:
        series = features[col]
        if series.isna().all():
            continue
        if series.nunique(dropna=False) <= 1:
            continue
        keep_columns.append(col)

    if not keep_columns:
        raise ValueError("No usable feature columns remain after dropping null/constant columns.")

    return features[keep_columns].copy()


def preprocess_features(train_df: pd.DataFrame, test_df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    train = train_df.copy()
    test = test_df.copy()

    categorical_cols = train.select_dtypes(include=["object", "string", "category", "bool"]).columns.tolist()
    numeric_cols = train.select_dtypes(include=[np.number]).columns.tolist()

    for col in numeric_cols:
        median_val = train[col].median()
        train[col] = train[col].fillna(median_val)
        test[col] = test[col].fillna(median_val)

    for col in categorical_cols:
        train[col] = train[col].astype("string").fillna("missing").astype("category")
        test[col] = test[col].astype("string").fillna("missing").astype("category")

    return train, test


def compute_metrics(task: str, y_true: pd.Series, y_pred: np.ndarray) -> Dict[str, float]:
    if task == "classification":
        return {
            "accuracy": float(accuracy_score(y_true, y_pred)),
            "f1_macro": float(f1_score(y_true, y_pred, average="macro")),
        }

    rmse = float(np.sqrt(mean_squared_error(y_true, y_pred)))
    return {"r2": float(r2_score(y_true, y_pred)), "rmse": rmse}


def get_wall_clock_time_map(automl: AutoML) -> Dict[str, Optional[float]]:
    wall_clock_map: Dict[str, Optional[float]] = {}
    estimator_names = list(automl.best_config_per_estimator.keys())

    # FLAML public API does not consistently expose per-estimator wall time.
    # If not present, keep it as None.
    maybe_time_map = getattr(automl, "time_to_find_best_model_per_estimator", None)
    if isinstance(maybe_time_map, dict):
        for est in estimator_names:
            val = maybe_time_map.get(est)
            wall_clock_map[est] = float(val) if val is not None else None
        return wall_clock_map

    for est in estimator_names:
        wall_clock_map[est] = None
    return wall_clock_map


def main() -> None:
    args = parse_args()
    set_seeds(SEED)

    repo_root = Path(__file__).resolve().parents[1]
    data_path = Path(args.data)
    if not data_path.is_absolute():
        data_path = (repo_root / data_path).resolve()

    if not data_path.exists():
        raise FileNotFoundError(f"Input file not found: {data_path}")
    if data_path.suffix.lower() != ".avro":
        raise ValueError(f"Input file must be an Avro file (.avro): {data_path}")

    df = load_avro_dataframe(data_path)
    if df.empty:
        raise ValueError("Loaded dataframe is empty.")
    if args.target not in df.columns:
        raise ValueError(f"Target column '{args.target}' not found in dataset columns.")

    y = df[args.target]
    X = clean_features(df.drop(columns=[args.target]))

    stratify_arg = y if args.task == "classification" else None
    X_train, X_test, y_train, y_test = train_test_split(
        X,
        y,
        test_size=0.2,
        random_state=SEED,
        stratify=stratify_arg,
    )

    X_train, X_test = preprocess_features(X_train, X_test)

    automl = AutoML()
    automl_settings = {
        "time_budget": int(args.time_budget),
        "metric": "accuracy" if args.task == "classification" else "r2",
        "task": args.task,
        "seed": SEED,
        "estimator_list": "auto",
    }
    automl.fit(X_train=X_train, y_train=y_train, **automl_settings)

    y_pred = automl.predict(X_test)
    metrics = compute_metrics(args.task, y_test, y_pred)

    data_examples_dir = repo_root / "data_examples"
    models_dir = repo_root / "models"
    data_examples_dir.mkdir(parents=True, exist_ok=True)
    models_dir.mkdir(parents=True, exist_ok=True)

    predictions_df = pd.DataFrame({"y_true": y_test.reset_index(drop=True), "y_pred": pd.Series(y_pred)})
    if args.task == "classification" and hasattr(automl, "predict_proba"):
        proba = automl.predict_proba(X_test)
        if proba is not None:
            classes = list(getattr(automl, "classes_", []))
            if len(classes) == proba.shape[1]:
                proba_cols = [f"y_proba_{cls}" for cls in classes]
            else:
                proba_cols = [f"y_proba_{i}" for i in range(proba.shape[1])]
            proba_df = pd.DataFrame(proba, columns=proba_cols)
            predictions_df = pd.concat([predictions_df, proba_df.reset_index(drop=True)], axis=1)

    predictions_path = data_examples_dir / "predictions_sample.csv"
    predictions_df.head(100).to_csv(predictions_path, index=False)

    best_loss_map = automl.best_loss_per_estimator
    best_config_map = automl.best_config_per_estimator
    wall_clock_map = get_wall_clock_time_map(automl)

    leaderboard_rows = []
    for estimator, loss in best_loss_map.items():
        config = best_config_map.get(estimator, {})
        leaderboard_rows.append(
            {
                "estimator": estimator,
                "best_validation_loss": loss,
                "best_config_json": json.dumps(config, default=str),
                "wall_clock_time_s": wall_clock_map.get(estimator),
            }
        )

    leaderboard_df = pd.DataFrame(leaderboard_rows)
    leaderboard_path = data_examples_dir / "leaderboard.csv"
    leaderboard_df.to_csv(leaderboard_path, index=False)

    model_path = models_dir / "automl_model.pkl"
    with model_path.open("wb") as f:
        pickle.dump(automl, f)

    print("\n=== AutoML Training Summary ===")
    print(f"Task: {args.task}")
    print(f"Metric (primary): {'accuracy' if args.task == 'classification' else 'r2'}")
    print(f"Best estimator: {automl.best_estimator}")
    print(f"Best config: {automl.best_config}")
    print(f"Best validation loss: {automl.best_loss}")
    print("Test metrics:")
    for metric_name, value in metrics.items():
        print(f"  - {metric_name}: {value:.6f}")
    print("Artifacts:")
    print(f"  - predictions sample: {predictions_path}")
    print(f"  - leaderboard: {leaderboard_path}")
    print(f"  - model pickle: {model_path}")
    print("==============================\n")


if __name__ == "__main__":
    main()
