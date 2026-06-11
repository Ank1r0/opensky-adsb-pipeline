"""
_build_assets.py — assembles the ordered demo asset folder.

Copies the result images under show-order names and renders the
recommendation table to a clickable PNG. Run:
    python documentation/demo_assets/_build_assets.py
"""
import shutil
from pathlib import Path
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[2]
DEST = Path(__file__).resolve().parent

# ── 1. Copy ML result images ────────────────────────────────────────────────
copies = [
    ("data_examples/clustering/elbow_curve.png",        "05_ML_Image_1_elbow_curve.png"),
    ("data_examples/clustering/cluster_scatter.png",    "06_ML_Image_2_clusters.png"),
    ("data_examples/dashboard/screenshots/dashboard_overview.png", "08_Dashboard_Overview.png"),
    ("data_examples/dashboard/screenshots/Chart 1.png", "09_Visualisation_Chart_1_signal_quality.png"),
    ("data_examples/dashboard/screenshots/Chart 2.png", "10_Visualisation_Chart_2_signal_vs_volume.png"),
    ("data_examples/dashboard/screenshots/Chart 3.png", "11_Visualisation_Chart_3_clusters.png"),
    ("data_examples/dashboard/screenshots/Chart 4.png", "12_Visualisation_Chart_4_streaming.png"),
    ("data_examples/dashboard/screenshots/Chart 5.png", "13_Visualisation_Chart_5_pagerank.png"),
    ("data_examples/dashboard/screenshots/Chart 6.png", "14_Visualisation_Chart_6_sensor_types.png"),
]
for src, name in copies:
    s = ROOT / src
    if s.exists():
        shutil.copy(s, DEST / name)
        print(f"  copied  {name}")
    else:
        print(f"  MISSING {src}")

# ── 2. Render the recommendation table to a PNG ─────────────────────────────
rec = pd.read_csv(ROOT / "data_examples/recommendation/recommendations_sample.csv")
prec = pd.read_csv(ROOT / "data_examples/recommendation/precision_at_k.csv")

show = rec[["region_label", "rank", "sensorSerialNumber", "predicted_score"]].head(10).copy()
show.columns = ["Region", "Rank", "Sensor ID", "Score"]
show["Score"] = show["Score"].round(2)

fig, ax = plt.subplots(figsize=(9, 4.2))
ax.axis("off")
fig.patch.set_facecolor("#0A1A2F")
_p5 = float(prec.loc[prec["metric"].str.contains("Precision", case=False), "value"].iloc[0])
ax.set_title(f"Top-5 recommended sensors per region   ·   Precision@5 = {_p5:.2f}",
             color="#2DD4BF", fontsize=14, fontweight="bold", pad=16)
tbl = ax.table(cellText=show.values, colLabels=show.columns,
               cellLoc="center", loc="center")
tbl.auto_set_font_size(False)
tbl.set_fontsize(11)
tbl.scale(1, 1.6)
for (r, c), cell in tbl.get_celld().items():
    cell.set_edgecolor("#1B3552")
    if r == 0:
        cell.set_facecolor("#1B3552"); cell.set_text_props(color="#E8F0F7", fontweight="bold")
    else:
        cell.set_facecolor("#142A44"); cell.set_text_props(color="#E8F0F7")
out = DEST / "07_ML_Image_3_recommendations.png"
plt.savefig(out, dpi=150, bbox_inches="tight", facecolor="#0A1A2F")
plt.close()
print(f"  rendered {out.name}")
print("Done.")
