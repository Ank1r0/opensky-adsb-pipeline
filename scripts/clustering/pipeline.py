"""
pipeline.py
Clustering pipeline for OpenSky ADS-B feature matrix.

Reads the feature matrix produced in Task 06, applies the elbow method to
select k, trains a K-Means model, evaluates it with Silhouette Score and
Davies-Bouldin Index, and saves cluster assignments and visualisations.

Usage:
    python scripts/clustering/pipeline.py

Output:
    data_examples/clustering/cluster_assignments.parquet
    data_examples/clustering/cluster_assignments_sample.csv
    data_examples/clustering/cluster_profile.csv
    data_examples/clustering/elbow_curve.png
    data_examples/clustering/cluster_scatter.png

Requires:
    pip install pandas pyarrow scikit-learn numpy matplotlib
"""

from pathlib import Path

import matplotlib
matplotlib.use("Agg")  # non-interactive backend — works without a display
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from sklearn.cluster import KMeans
from sklearn.metrics import davies_bouldin_score, silhouette_score

# ── Paths ─────────────────────────────────────────────────────────────────────

ROOT             = Path(__file__).resolve().parents[2]
FEATURE_MATRIX   = ROOT / "data_examples" / "feature_engineering" / "feature_matrix.parquet"
CLEANED_PARQUET  = ROOT / "data_examples" / "big_data_processing" / "cleaned.parquet"
OUTPUT_DIR       = ROOT / "data_examples" / "clustering"

# ── Constants ─────────────────────────────────────────────────────────────────

K_RANGE             = range(2, 11)   # k values to evaluate in elbow method
SILHOUETTE_SAMPLE   = 10_000         # rows to sample for Silhouette / DBI (O(n^2) cost)
RANDOM_STATE        = 42


# ── Step 1 — Load ─────────────────────────────────────────────────────────────


def load(path: Path) -> np.ndarray:
    print(f"[1/7] Loading feature matrix from {path.name}...")
    df = pd.read_parquet(path)
    X  = df.values
    print(f"      Shape: {X.shape[0]:,} rows x {X.shape[1]} components\n")
    return X


# ── Step 2 — Elbow method ─────────────────────────────────────────────────────


def elbow_method(X: np.ndarray) -> dict[int, float]:
    print(f"[2/7] Elbow method — fitting K-Means for k = {min(K_RANGE)} to {max(K_RANGE)}...")
    wcss = {}
    for k in K_RANGE:
        km = KMeans(n_clusters=k, random_state=RANDOM_STATE, n_init=10)
        km.fit(X)
        wcss[k] = km.inertia_
        print(f"      k={k:2d}  WCSS={wcss[k]:,.0f}")
    print()
    return wcss


# ── Step 3 — Plot elbow curve ─────────────────────────────────────────────────


def plot_elbow(wcss: dict[int, float], chosen_k: int, out_path: Path) -> None:
    print(f"[3/7] Saving elbow curve -> {out_path.name}...")
    fig, ax = plt.subplots(figsize=(8, 4))
    ks      = list(wcss.keys())
    values  = list(wcss.values())

    ax.plot(ks, values, marker="o", linewidth=2, color="#2c7bb6")
    ax.axvline(x=chosen_k, color="#d7191c", linestyle="--",
               label=f"Chosen k = {chosen_k}")
    ax.set_xlabel("Number of clusters (k)")
    ax.set_ylabel("WCSS (inertia)")
    ax.set_title("Elbow Method — K-Means WCSS vs k")
    ax.set_xticks(ks)
    ax.legend()
    ax.grid(True, alpha=0.3)
    fig.tight_layout()
    fig.savefig(out_path, dpi=150)
    plt.close(fig)
    print(f"      Saved\n")


# ── Step 4 — Choose k from elbow ─────────────────────────────────────────────


def choose_k(wcss: dict[int, float]) -> int:
    """
    Kneedle-style elbow detection: find the k where the second derivative
    of WCSS is largest (the sharpest bend in the curve).
    """
    ks     = np.array(list(wcss.keys()))
    values = np.array(list(wcss.values()))

    # Normalise to [0, 1] then find point of maximum curvature
    y_norm  = (values - values.min()) / (values.max() - values.min())
    x_norm  = (ks     - ks.min())     / (ks.max()     - ks.min())
    diffs   = np.diff(y_norm) / np.diff(x_norm)
    diffs2  = np.diff(diffs)
    elbow_i = np.argmax(np.abs(diffs2)) + 1   # +1 offset from double diff
    chosen  = int(ks[elbow_i])
    print(f"[4/7] Chosen k = {chosen} (elbow detection on normalised WCSS curve)\n")
    return chosen


# ── Step 5 — Train final model + evaluate ────────────────────────────────────


def train_and_evaluate(X: np.ndarray, k: int) -> tuple[KMeans, np.ndarray]:
    print(f"[5/7] Training final K-Means with k={k}...")
    km     = KMeans(n_clusters=k, random_state=RANDOM_STATE, n_init=10)
    labels = km.fit_predict(X)
    print(f"      Training complete")

    # Silhouette Score and DBI on a random sample (full dataset is too slow)
    idx    = np.random.default_rng(RANDOM_STATE).choice(
        len(X), size=min(SILHOUETTE_SAMPLE, len(X)), replace=False
    )
    X_s, labels_s = X[idx], labels[idx]

    sil = silhouette_score(X_s, labels_s)
    dbi = davies_bouldin_score(X_s, labels_s)

    print(f"\n      --- Evaluation (sample n={len(idx):,}) ---")
    print(f"      Silhouette Score : {sil:.4f}  (range -1 to +1, higher is better)")
    print(f"      Davies-Bouldin   : {dbi:.4f}  (lower is better)")
    print(f"      WCSS (inertia)   : {km.inertia_:,.0f}\n")

    # Cluster distribution
    unique, counts = np.unique(labels, return_counts=True)
    print("      Cluster distribution:")
    for c, n in zip(unique, counts):
        print(f"        Cluster {c}: {n:,} rows ({n / len(labels) * 100:.1f}%)")
    print()

    return km, labels


# ── Step 6 — Scatter plot ─────────────────────────────────────────────────────


def plot_scatter(X: np.ndarray, labels: np.ndarray, k: int, out_path: Path) -> None:
    print(f"[6/7] Saving cluster scatter plot (PC1 vs PC2) -> {out_path.name}...")
    # Sample for readable plot
    n      = min(20_000, len(X))
    idx    = np.random.default_rng(RANDOM_STATE).choice(len(X), size=n, replace=False)
    X_s    = X[idx]
    lab_s  = labels[idx]

    fig, ax = plt.subplots(figsize=(9, 6))
    cmap    = plt.get_cmap("tab10")
    for c in range(k):
        mask = lab_s == c
        ax.scatter(X_s[mask, 0], X_s[mask, 1],
                   s=4, alpha=0.4, color=cmap(c), label=f"Cluster {c}")

    ax.set_xlabel("PC1")
    ax.set_ylabel("PC2")
    ax.set_title(f"K-Means Clusters (k={k}) — PC1 vs PC2  [sample n={n:,}]")
    ax.legend(markerscale=3, loc="best")
    ax.grid(True, alpha=0.2)
    fig.tight_layout()
    fig.savefig(out_path, dpi=150)
    plt.close(fig)
    print(f"      Saved\n")


# ── Step 7 — Save outputs ─────────────────────────────────────────────────────


def save(X: np.ndarray, labels: np.ndarray, k: int) -> None:
    print("[7/7] Saving outputs...")
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    # Cluster assignments — feature matrix + cluster label
    cols = [f"PC{i}" for i in range(1, X.shape[1] + 1)]
    df   = pd.DataFrame(X, columns=cols)
    df["cluster"] = labels

    parquet_path = OUTPUT_DIR / "cluster_assignments.parquet"
    df.to_parquet(parquet_path, index=False)
    print(f"      cluster_assignments.parquet  — {df.shape[0]:,} rows x {df.shape[1]} columns")

    sample_path = OUTPUT_DIR / "cluster_assignments_sample.csv"
    df.head(10).to_csv(sample_path, index=False)
    print(f"      cluster_assignments_sample.csv — 10 rows")

    # Cluster profile — mean of each PC per cluster + size
    profile = df.groupby("cluster").agg(
        count=("PC1", "size"),
        **{f"mean_{c}": (c, "mean") for c in cols}
    ).reset_index()
    profile_path = OUTPUT_DIR / "cluster_profile.csv"
    profile.to_csv(profile_path, index=False)
    print(f"      cluster_profile.csv — {len(profile)} clusters\n")

    # Join with cleaned data for original-feature means per cluster
    if CLEANED_PARQUET.exists():
        print("      Building original-feature profile from cleaned.parquet...")
        raw_cols = [
            "sensorType", "RSSIPacket", "DF", "TypeCode",
            "Altitude_ft", "Speed_kt", "VertRate_fpm",
            "sensorLatitude", "sensorLongitude",
            "aircraft_lat", "aircraft_lon",
        ]
        cleaned = pd.read_parquet(CLEANED_PARQUET, columns=[c for c in raw_cols if c])
        num_cols = cleaned.select_dtypes(include="number").columns.tolist()
        cleaned["cluster"] = labels

        raw_profile = cleaned.groupby("cluster")[num_cols].median().reset_index()
        raw_profile_path = OUTPUT_DIR / "cluster_raw_profile.csv"
        raw_profile.to_csv(raw_profile_path, index=False)
        print(f"      cluster_raw_profile.csv — median of original features per cluster\n")

    print(f"      All outputs written to {OUTPUT_DIR}\n")


# ── Main ──────────────────────────────────────────────────────────────────────


def run() -> None:
    print("=== Clustering Pipeline ===\n")
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    X        = load(FEATURE_MATRIX)
    wcss     = elbow_method(X)
    k        = choose_k(wcss)
    plot_elbow(wcss, k, OUTPUT_DIR / "elbow_curve.png")
    km, labels = train_and_evaluate(X, k)
    plot_scatter(X, labels, k, OUTPUT_DIR / "cluster_scatter.png")
    save(X, labels, k)

    print("=== Done ===")


if __name__ == "__main__":
    run()
