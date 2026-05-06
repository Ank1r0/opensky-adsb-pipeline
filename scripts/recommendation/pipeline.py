"""
pipeline.py
Sensor recommendation pipeline for OpenSky ADS-B data.

Adapted recommendation approach:
    Standard user-item collaborative filtering is not directly applicable
    to ADS-B sensor data because there are no user identities or explicit
    ratings. The adaptation maps geographic grid cells (1x1 degree boxes)
    as "users" and ground sensors as "items". The interaction strength is
    the number of ADS-B messages a sensor received from aircraft flying
    over that grid cell. SVD-based matrix factorisation then recommends
    the most relevant sensors for any given study region.

Usage:
    python scripts/recommendation/pipeline.py

Output:
    data_examples/recommendation/interaction_matrix.csv
    data_examples/recommendation/recommendations.csv
    data_examples/recommendation/recommendations_sample.csv
    data_examples/recommendation/precision_at_k.csv

Requires:
    pip install pandas pyarrow numpy scipy matplotlib scikit-learn
"""

from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from scipy.sparse import csr_matrix
from scipy.sparse.linalg import svds
from sklearn.model_selection import train_test_split

# ── Paths ─────────────────────────────────────────────────────────────────────

ROOT         = Path(__file__).resolve().parents[2]
CLEANED      = ROOT / "data_examples" / "big_data_processing" / "cleaned.parquet"
OUTPUT_DIR   = ROOT / "data_examples" / "recommendation"

# ── Constants ─────────────────────────────────────────────────────────────────

GRID_SIZE    = 1        # degrees per grid cell
TOP_K        = 5        # recommendations per region
SVD_FACTORS  = 10       # latent factors
TEST_SIZE    = 0.20     # 80/20 split
RANDOM_STATE = 42

# Approximate country labels for known grid cells (for readability)
REGION_LABELS = {
    "51_-1": "UK (London area)",
    "51_0":  "UK (Southeast)",
    "50_0":  "English Channel / Northern France",
    "50_8":  "Germany (Frankfurt area)",
    "51_8":  "Germany (Central)",
    "52_8":  "Germany (North-Central)",
    "53_8":  "Germany (Hamburg area)",
    "47_8":  "Switzerland / Austria",
    "48_8":  "Germany (Munich area)",
    "49_8":  "Germany (Nuremberg area)",
    "50_4":  "Belgium / Luxembourg",
    "51_4":  "Netherlands (South)",
    "52_4":  "Netherlands (Amsterdam area)",
    "48_2":  "France (Paris area)",
    "47_7":  "Switzerland (Bern area)",
    "46_8":  "Switzerland (South)",
}


# ── Step 1 — Load and filter ───────────────────────────────────────────────────


def load_and_filter(path: Path) -> pd.DataFrame:
    print("[1/8] Loading cleaned.parquet and filtering rows with aircraft position...")
    df  = pd.read_parquet(path)
    pos = df[df["aircraft_lat"].notna() & df["aircraft_lon"].notna()].copy()
    print(f"      Total rows        : {len(df):,}")
    print(f"      Rows with position: {len(pos):,} ({len(pos)/len(df)*100:.1f}%)\n")
    return pos


# ── Step 2 — Assign grid cells ────────────────────────────────────────────────


def assign_grid_cells(df: pd.DataFrame) -> pd.DataFrame:
    print("[2/8] Assigning 1x1 degree geographic grid cells...")
    df["grid_lat"]  = np.floor(df["aircraft_lat"] / GRID_SIZE).astype(int) * GRID_SIZE
    df["grid_lon"]  = np.floor(df["aircraft_lon"] / GRID_SIZE).astype(int) * GRID_SIZE
    df["grid_cell"] = df["grid_lat"].astype(str) + "_" + df["grid_lon"].astype(str)
    print(f"      Unique grid cells : {df['grid_cell'].nunique()}")
    print(f"      Unique sensors    : {df['sensorSerialNumber'].nunique()}\n")
    return df


# ── Step 3 — Build interaction matrix ─────────────────────────────────────────


def build_interactions(df: pd.DataFrame) -> pd.DataFrame:
    print("[3/8] Building region x sensor interaction matrix...")
    interactions = (
        df.groupby(["grid_cell", "sensorSerialNumber"])
        .size()
        .reset_index(name="message_count")
    )
    print(f"      Interaction pairs : {len(interactions):,}")
    print(f"      Min count         : {interactions['message_count'].min()}")
    print(f"      Max count         : {interactions['message_count'].max()}")
    print(f"      Mean count        : {interactions['message_count'].mean():.1f}\n")
    return interactions


# ── Step 4 — Encode IDs and split ─────────────────────────────────────────────


def encode_and_split(interactions: pd.DataFrame):
    print("[4/8] Encoding IDs and splitting train/test (80/20)...")

    # Encode grid cells and sensors as consecutive integers for matrix indexing
    grid_cells  = interactions["grid_cell"].unique()
    sensors     = interactions["sensorSerialNumber"].unique()

    cell_to_idx = {c: i for i, c in enumerate(grid_cells)}
    sensor_to_idx = {s: i for i, s in enumerate(sensors)}
    idx_to_cell   = {i: c for c, i in cell_to_idx.items()}
    idx_to_sensor = {i: s for s, i in sensor_to_idx.items()}

    interactions = interactions.copy()
    interactions["cell_idx"]   = interactions["grid_cell"].map(cell_to_idx)
    interactions["sensor_idx"] = interactions["sensorSerialNumber"].map(sensor_to_idx)

    train, test = train_test_split(
        interactions, test_size=TEST_SIZE, random_state=RANDOM_STATE
    )
    print(f"      Train interactions: {len(train):,}")
    print(f"      Test interactions : {len(test):,}")
    print(f"      Grid cells        : {len(grid_cells)}")
    print(f"      Sensors           : {len(sensors)}\n")

    return train, test, cell_to_idx, sensor_to_idx, idx_to_cell, idx_to_sensor


# ── Step 5 — Build sparse matrix and apply SVD ────────────────────────────────


def train_svd(train: pd.DataFrame, n_cells: int, n_sensors: int):
    print(f"[5/8] Building sparse matrix and applying SVD (k={SVD_FACTORS} factors)...")

    # Build sparse interaction matrix from training data
    R = csr_matrix(
        (train["message_count"].values,
         (train["cell_idx"].values, train["sensor_idx"].values)),
        shape=(n_cells, n_sensors),
        dtype=float,
    )
    density = R.nnz / (n_cells * n_sensors) * 100
    print(f"      Matrix shape      : {R.shape}")
    print(f"      Non-zero entries  : {R.nnz:,}")
    print(f"      Matrix density    : {density:.1f}%")

    # SVD: R ≈ U * diag(sigma) * Vt
    k = min(SVD_FACTORS, min(n_cells, n_sensors) - 1)
    U, sigma, Vt = svds(R, k=k)

    # Reconstruct predicted full matrix
    R_pred = np.dot(U * sigma, Vt)

    # Zero out already-seen interactions in training (don't re-recommend)
    seen_mask = np.zeros_like(R_pred)
    seen_mask[train["cell_idx"].values, train["sensor_idx"].values] = 1
    R_pred_masked = R_pred * (1 - seen_mask)

    print(f"      SVD complete — latent factors: {k}\n")
    return R_pred_masked, R_pred


# ── Step 6 — Evaluate Precision@K ─────────────────────────────────────────────


def evaluate(test: pd.DataFrame, R_pred_masked: np.ndarray, k: int = TOP_K) -> float:
    print(f"[6/8] Evaluating Precision@{k}...")

    # Group test interactions by grid cell
    test_by_cell = test.groupby("cell_idx")["sensor_idx"].apply(set).to_dict()

    precisions = []
    for cell_idx, relevant_sensors in test_by_cell.items():
        # Top-K recommended sensors for this cell (from masked predictions)
        scores      = R_pred_masked[cell_idx]
        top_k_idxs  = np.argsort(scores)[::-1][:k]
        hits        = len(set(top_k_idxs) & relevant_sensors)
        precisions.append(hits / k)

    mean_precision = np.mean(precisions)
    print(f"      Test grid cells   : {len(test_by_cell)}")
    print(f"      Precision@{k}      : {mean_precision:.4f}")
    print(f"      Interpretation    : On average, {mean_precision*100:.1f}% of the top-{k} "
          f"recommended sensors per region are sensors that actually received messages "
          f"from aircraft in that region (held-out test set)\n")
    return mean_precision


# ── Step 7 — Generate recommendations ─────────────────────────────────────────


def generate_recommendations(
    R_pred_masked: np.ndarray,
    idx_to_cell: dict,
    idx_to_sensor: dict,
    k: int = TOP_K,
) -> pd.DataFrame:
    print(f"[7/8] Generating top-{k} sensor recommendations per region...")

    rows = []
    for cell_idx in range(R_pred_masked.shape[0]):
        scores     = R_pred_masked[cell_idx]
        top_k_idxs = np.argsort(scores)[::-1][:k]
        cell_name  = idx_to_cell[cell_idx]
        label      = REGION_LABELS.get(cell_name, f"Region {cell_name}")

        for rank, sensor_idx in enumerate(top_k_idxs, start=1):
            rows.append({
                "grid_cell":        cell_name,
                "region_label":     label,
                "rank":             rank,
                "sensorSerialNumber": idx_to_sensor[sensor_idx],
                "predicted_score":  round(float(scores[sensor_idx]), 4),
            })

    df_recs = pd.DataFrame(rows)
    print(f"      Recommendations generated: {len(df_recs):,} "
          f"({df_recs['grid_cell'].nunique()} regions x top-{k})\n")
    return df_recs


# ── Step 8 — Save outputs ─────────────────────────────────────────────────────


def save(interactions: pd.DataFrame, df_recs: pd.DataFrame,
         precision: float, idx_to_cell: dict, idx_to_sensor: dict) -> None:
    print("[8/8] Saving outputs...")
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    # Interaction matrix (human-readable)
    int_out = interactions[["grid_cell", "sensorSerialNumber", "message_count"]].copy()
    int_out["region_label"] = int_out["grid_cell"].map(
        lambda c: REGION_LABELS.get(c, f"Region {c}")
    )
    int_path = OUTPUT_DIR / "interaction_matrix.csv"
    int_out.to_csv(int_path, index=False)
    print(f"      interaction_matrix.csv     — {len(int_out):,} rows")

    # Full recommendations
    rec_path = OUTPUT_DIR / "recommendations.csv"
    df_recs.to_csv(rec_path, index=False)
    print(f"      recommendations.csv        — {len(df_recs):,} rows")

    # Sample — top-5 for 5 well-known regions
    known = [c for c in REGION_LABELS if c in df_recs["grid_cell"].values][:5]
    sample = df_recs[df_recs["grid_cell"].isin(known)]
    sample_path = OUTPUT_DIR / "recommendations_sample.csv"
    sample.to_csv(sample_path, index=False)
    print(f"      recommendations_sample.csv — {len(sample)} rows (5 regions x top-{TOP_K})")

    # Precision@K result
    prec_df = pd.DataFrame([{
        "metric":        f"Precision@{TOP_K}",
        "value":         round(precision, 4),
        "interpretation": (
            f"On average {precision*100:.1f}% of the top-{TOP_K} recommended sensors "
            f"per region match sensors that genuinely received messages from that region "
            f"in the held-out test set."
        )
    }])
    prec_path = OUTPUT_DIR / "precision_at_k.csv"
    prec_df.to_csv(prec_path, index=False)
    print(f"      precision_at_k.csv         — evaluation metric\n")
    print(f"      All outputs written to {OUTPUT_DIR}\n")


# ── Print sample recommendations ─────────────────────────────────────────────


def print_sample(df_recs: pd.DataFrame) -> None:
    known = [c for c in REGION_LABELS if c in df_recs["grid_cell"].values][:5]
    print("=== Sample Recommendations (top-5 sensors per region) ===\n")
    for cell in known:
        label = REGION_LABELS.get(cell, cell)
        top   = df_recs[df_recs["grid_cell"] == cell].sort_values("rank")
        print(f"  {label} ({cell})")
        for _, row in top.iterrows():
            print(f"    #{int(row['rank'])}  sensor {row['sensorSerialNumber']:>12}  "
                  f"score: {row['predicted_score']:.4f}")
        print()


# ── Main ──────────────────────────────────────────────────────────────────────


def run() -> None:
    print("=== Sensor Recommendation Pipeline ===\n")
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    df           = load_and_filter(CLEANED)
    df           = assign_grid_cells(df)
    interactions = build_interactions(df)

    (train, test,
     cell_to_idx, sensor_to_idx,
     idx_to_cell, idx_to_sensor) = encode_and_split(interactions)

    n_cells   = len(cell_to_idx)
    n_sensors = len(sensor_to_idx)

    R_pred_masked, _ = train_svd(train, n_cells, n_sensors)
    precision        = evaluate(test, R_pred_masked)
    df_recs          = generate_recommendations(R_pred_masked, idx_to_cell, idx_to_sensor)

    save(interactions, df_recs, precision, idx_to_cell, idx_to_sensor)
    print_sample(df_recs)

    print("=== Done ===")


if __name__ == "__main__":
    run()
