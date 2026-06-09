"""
train_stream_model.py
Trains and saves a scikit-learn inference pipeline for use in the
Spark Structured Streaming job (Task 10).

The pipeline consists of:
  1. Median imputation  (SimpleImputer)
  2. Standard scaling   (StandardScaler)
  3. K-Means clustering (k=3, matching Task 07)

Only features that are reliably present in every ADS-B streaming message
are used — no PCA, because PCA requires all 25 features to be present
simultaneously, which is not guaranteed in a sparse streaming record.

Outputs written to data_examples/streaming_analytics/:
  stream_model.pkl        — fitted sklearn Pipeline (imputer + scaler + kmeans)
  stream_features.pkl     — ordered list of feature column names
  cluster_centroids.csv   — cluster centroids in original feature space

Usage:
    python scripts/streaming/train_stream_model.py
"""

from pathlib import Path
import numpy as np
import pandas as pd
import joblib
from sklearn.cluster import KMeans
from sklearn.impute import SimpleImputer
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

# ── Paths ─────────────────────────────────────────────────────────────────────

ROOT       = Path(__file__).resolve().parents[2]
INPUT      = ROOT / "data_examples" / "big_data_processing" / "cleaned.parquet"
OUTPUT_DIR = ROOT / "data_examples" / "streaming_analytics"

# ── Features ──────────────────────────────────────────────────────────────────

# These fields are present in every ADS-B streaming JSON message produced by
# producer.py — each field is numeric and directly interpretable.
STREAM_FEATURES = [
    "RSSIPacket",        # signal strength — always present
    "DF",                # downlink format — always present
    "TypeCode",          # message type — determines which other fields are populated
    "Altitude_ft",       # null for non-position messages -> imputed to median
    "Speed_kt",          # null for non-velocity messages -> imputed to median
    "VertRate_fpm",      # null for non-velocity messages -> imputed to median
    "sensorLatitude",    # null for sensors without known position -> imputed
    "sensorLongitude",   # null for sensors without known position -> imputed
]

N_CLUSTERS   = 3     # matches Task 07 clustering (elbow method chose k=3)
RANDOM_STATE = 42


# ── Main ──────────────────────────────────────────────────────────────────────

def main() -> None:
    print("=== Train Stream Inference Model ===\n")
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    # ── Load data ──────────────────────────────────────────────────────────
    print(f"[1/4] Loading {INPUT.name}...")
    df   = pd.read_parquet(INPUT)
    cols = [c for c in STREAM_FEATURES if c in df.columns]
    X    = df[cols].copy()
    print(f"      {len(X):,} rows x {len(cols)} features\n")

    # ── Build and fit pipeline ─────────────────────────────────────────────
    print(f"[2/4] Fitting pipeline (imputer + scaler + KMeans k={N_CLUSTERS})...")
    pipeline = Pipeline([
        ("imputer", SimpleImputer(strategy="median")),
        ("scaler",  StandardScaler()),
        ("kmeans",  KMeans(n_clusters=N_CLUSTERS, random_state=RANDOM_STATE,
                           n_init=10, max_iter=300)),
    ])
    pipeline.fit(X)

    labels      = pipeline.predict(X)
    counts      = pd.Series(labels).value_counts().sort_index()
    print(f"      Cluster distribution: { {i: int(counts[i]) for i in counts.index} }\n")

    # ── Save model and feature list ────────────────────────────────────────
    print("[3/4] Saving model artefacts...")
    model_path    = OUTPUT_DIR / "stream_model.pkl"
    features_path = OUTPUT_DIR / "stream_features.pkl"
    joblib.dump(pipeline, model_path)
    joblib.dump(cols,     features_path)
    print(f"      stream_model.pkl    -> {model_path}")
    print(f"      stream_features.pkl -> {features_path}\n")

    # ── Save cluster centroids in original feature space ───────────────────
    print("[4/4] Saving cluster centroids...")
    scaler    = pipeline.named_steps["scaler"]
    kmeans    = pipeline.named_steps["kmeans"]
    centroids = scaler.inverse_transform(kmeans.cluster_centers_)
    centroid_df = pd.DataFrame(centroids, columns=cols)
    centroid_df.insert(0, "cluster", range(N_CLUSTERS))
    centroid_df = centroid_df.round(2)

    centroid_path = OUTPUT_DIR / "cluster_centroids.csv"
    centroid_df.to_csv(centroid_path, index=False)
    print(f"      cluster_centroids.csv -> {centroid_path}")
    print()
    print(centroid_df.to_string(index=False))
    print()
    print("=== Done ===")


if __name__ == "__main__":
    main()
