"""
pipeline.py
Feature engineering pipeline for OpenSky ADS-B data.

Reads the cleaned Parquet dataset produced by the Task 04/05 pipeline,
applies feature extraction, encoding, normalisation, and PCA dimensionality
reduction, and writes the resulting feature matrix to Parquet.

Usage:
    python scripts/feature_engineering/pipeline.py

Output:
    data_examples/feature_engineering/feature_matrix.parquet
    data_examples/feature_engineering/feature_matrix_sample.csv
    data_examples/feature_engineering/pca_explained_variance.csv

Requires:
    pip install pandas pyarrow scikit-learn numpy
"""

import sys
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.decomposition import PCA
from sklearn.impute import SimpleImputer
from sklearn.preprocessing import StandardScaler

# ── Paths ─────────────────────────────────────────────────────────────────────

ROOT       = Path(__file__).resolve().parents[2]
INPUT      = ROOT / "data_examples" / "big_data_processing" / "cleaned.parquet"
OUTPUT_DIR = ROOT / "data_examples" / "feature_engineering"

# ── Constants ─────────────────────────────────────────────────────────────────

# Columns that carry no useful signal for ML
DROP_COLS = [
    "SurfaceMovement",  # 99.9% null, single value
    "Callsign",         # 99% null
    "Squawk",           # 96% null
    "timestamp_utc",    # redundant with timeAtServer
    "ICAO",             # 23k unique identifiers — use as group key in Task 07, not as a feature
    "sensorSerialNumber",  # high-cardinality ID — not a measurable feature
]

DESCEND_THRESHOLD_FPM = -500   # below this -> aircraft is descending
ASCEND_THRESHOLD_FPM  =  500   # above this -> aircraft is ascending
PCA_COMPONENTS        = 15     # upper bound; elbow selection logged at runtime


# ── Helpers ───────────────────────────────────────────────────────────────────


def haversine_km(lat1: pd.Series, lon1: pd.Series,
                 lat2: pd.Series, lon2: pd.Series) -> pd.Series:
    """Vectorised haversine distance in kilometres."""
    R = 6371.0
    lat1, lon1, lat2, lon2 = map(np.radians, [lat1, lon1, lat2, lon2])
    dlat = lat2 - lat1
    dlon = lon2 - lon1
    a    = np.sin(dlat / 2) ** 2 + np.cos(lat1) * np.cos(lat2) * np.sin(dlon / 2) ** 2
    return R * 2 * np.arcsin(np.sqrt(a))


# ── Pipeline steps ────────────────────────────────────────────────────────────


def load(path: Path) -> pd.DataFrame:
    print(f"[1/8] Loading {path.name}...")
    df = pd.read_parquet(path)
    print(f"      {df.shape[0]:,} rows × {df.shape[1]} columns\n")
    return df


def drop_columns(df: pd.DataFrame) -> pd.DataFrame:
    print("[2/8] Dropping low-signal columns...")
    existing = [c for c in DROP_COLS if c in df.columns]
    df = df.drop(columns=existing)
    print(f"      Dropped: {existing}")
    print(f"      Remaining columns: {df.shape[1]}\n")
    return df


def engineer_features(df: pd.DataFrame) -> pd.DataFrame:
    print("[3/8] Engineering derived features...")

    # Binary flags — turns sparse columns into explicit signals
    df["has_position"] = df["aircraft_lat"].notna().astype(int)
    df["has_velocity"] = df["Speed_kt"].notna().astype(int)

    # Flight phase indicators
    df["is_descending"] = ((df["VertRate_fpm"] < DESCEND_THRESHOLD_FPM)).astype(int)
    df["is_ascending"]  = ((df["VertRate_fpm"] > ASCEND_THRESHOLD_FPM)).astype(int)

    # Sensor-to-aircraft distance (km) — only where both coords are present
    mask = (
        df["sensorLatitude"].notna()  &
        df["sensorLongitude"].notna() &
        df["aircraft_lat"].notna()    &
        df["aircraft_lon"].notna()
    )
    df["sensor_aircraft_dist_km"] = np.nan
    df.loc[mask, "sensor_aircraft_dist_km"] = haversine_km(
        df.loc[mask, "sensorLatitude"],
        df.loc[mask, "sensorLongitude"],
        df.loc[mask, "aircraft_lat"],
        df.loc[mask, "aircraft_lon"],
    )

    new_cols = ["has_position", "has_velocity", "is_descending",
                "is_ascending", "sensor_aircraft_dist_km"]
    print(f"      Added: {new_cols}\n")
    return df


def encode_categoricals(df: pd.DataFrame) -> pd.DataFrame:
    print("[4/8] Encoding categorical columns...")

    # sensorType — 4 values, one-hot
    ohe = pd.get_dummies(df["sensorType"], prefix="sensor", dtype=int)
    df  = pd.concat([df.drop(columns=["sensorType"]), ohe], axis=1)
    print(f"      sensorType -> one-hot: {list(ohe.columns)}")

    # SpeedType — binary (GS=1, TAS=0, null=0)
    df["SpeedType_is_GS"] = (df["SpeedType"] == "GS").astype(int)
    df = df.drop(columns=["SpeedType"])
    print(f"      SpeedType -> binary: SpeedType_is_GS\n")

    return df


def impute(df: pd.DataFrame) -> pd.DataFrame:
    print("[5/8] Imputing nulls with column medians...")
    numeric_cols = df.select_dtypes(include="number").columns.tolist()
    before_nulls = df[numeric_cols].isnull().sum().sum()

    imputer        = SimpleImputer(strategy="median")
    df[numeric_cols] = imputer.fit_transform(df[numeric_cols])

    after_nulls = df[numeric_cols].isnull().sum().sum()
    print(f"      Null values in numeric cols: {before_nulls:,} -> {after_nulls:,}\n")
    return df


def scale(df: pd.DataFrame) -> tuple[pd.DataFrame, list[str]]:
    print("[6/8] Standardising numeric features (StandardScaler)...")
    numeric_cols   = df.select_dtypes(include="number").columns.tolist()
    scaler         = StandardScaler()
    df[numeric_cols] = scaler.fit_transform(df[numeric_cols])
    print(f"      Scaled {len(numeric_cols)} columns\n")
    return df, numeric_cols


def run_pca(df: pd.DataFrame, feature_cols: list[str]) -> tuple[pd.DataFrame, pd.DataFrame]:
    print(f"[7/8] Running PCA (n_components={PCA_COMPONENTS})...")
    X   = df[feature_cols].values
    pca = PCA(n_components=PCA_COMPONENTS, random_state=42)
    X_pca = pca.fit_transform(X)

    # Explained variance table
    ev = pca.explained_variance_ratio_
    ev_df = pd.DataFrame({
        "component":           range(1, PCA_COMPONENTS + 1),
        "explained_variance":  np.round(ev, 6),
        "cumulative_variance": np.round(np.cumsum(ev), 6),
    })

    print("\n      Explained variance per component:")
    print(f"      {'PC':<6} {'Explained':>12} {'Cumulative':>12}")
    for _, row in ev_df.iterrows():
        marker = " ←" if row["cumulative_variance"] >= 0.90 and \
                         (row["component"] == 1 or ev_df.loc[
                             ev_df["component"] == row["component"] - 1,
                             "cumulative_variance"
                         ].values[0] < 0.90) else ""
        print(f"      PC{int(row['component']):<4} {row['explained_variance']:>12.4%} "
              f"{row['cumulative_variance']:>12.4%}{marker}")

    # Build output DataFrame with PCA columns
    pc_cols  = [f"PC{i}" for i in range(1, PCA_COMPONENTS + 1)]
    df_pca   = pd.DataFrame(X_pca, columns=pc_cols)
    print(f"\n      Feature matrix shape: {df_pca.shape}\n")
    return df_pca, ev_df


def save(df_pca: pd.DataFrame, ev_df: pd.DataFrame) -> None:
    print("[8/8] Saving outputs...")
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    # Full feature matrix
    matrix_path = OUTPUT_DIR / "feature_matrix.parquet"
    df_pca.to_parquet(matrix_path, index=False)
    print(f"      feature_matrix.parquet  — {df_pca.shape[0]:,} rows × {df_pca.shape[1]} columns")

    # 5-row sample
    sample_path = OUTPUT_DIR / "feature_matrix_sample.csv"
    df_pca.head(5).to_csv(sample_path, index=False)
    print(f"      feature_matrix_sample.csv — 5 rows")

    # Explained variance table
    ev_path = OUTPUT_DIR / "pca_explained_variance.csv"
    ev_df.to_csv(ev_path, index=False)
    print(f"      pca_explained_variance.csv — {len(ev_df)} components")

    print(f"\n      All outputs written to {OUTPUT_DIR}\n")


# ── Main ──────────────────────────────────────────────────────────────────────


def run() -> None:
    print("=== Feature Engineering Pipeline ===\n")

    df                = load(INPUT)
    df                = drop_columns(df)
    df                = engineer_features(df)
    df                = encode_categoricals(df)
    df                = impute(df)
    df, feature_cols  = scale(df)
    df_pca, ev_df     = run_pca(df, feature_cols)
    save(df_pca, ev_df)

    print("=== Done ===")


if __name__ == "__main__":
    run()
