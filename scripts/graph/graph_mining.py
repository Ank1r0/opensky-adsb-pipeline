"""
graph_mining.py
ADS-B Sensor–Aircraft Graph Analytics — Task 11

Graph construction:
  Nodes  — ground sensors (sensorSerialNumber, prefixed S_)
           and aircraft (ICAO hex ID, prefixed A_)
  Edges  — directed, sensor -> aircraft; one edge per unique pair
  Weight — number of ADS-B messages the sensor received from that aircraft

Analytics (PySpark DataFrames + NetworkX):
  1. PageRank (20 iterations, damping=0.85) — iterative PySpark implementation
  2. Degree distribution (in-degree + out-degree) — PySpark groupBy
  3. Community detection (Label Propagation) — NetworkX on top-200 subgraph
  4. Visualisation — NetworkX + matplotlib, top-50 nodes by PageRank

Why PySpark without GraphFrames:
  GraphFrames does not yet publish a Spark 4.x compatible JAR.
  PageRank and degree distribution are implemented directly with PySpark
  DataFrame operations (all JVM-side, no Python workers required).
  NetworkX handles community detection and visualisation on the subgraph.

Why PySpark over pure NetworkX:
  The full graph (57 K nodes, 70 K edges) could fit in memory, but using
  PySpark keeps the pipeline consistent with Tasks 05 and 10 and scales
  without code changes if the dataset grows.

Outputs written to data_examples/graph_mining/:
  nodes.csv                  all nodes with type label
  edges.csv                  all edges with weight
  pagerank_top20.csv         top-20 nodes by PageRank
  degree_distribution.csv    in/out degree per node
  community_assignments.csv  community label per node (top-200 subgraph)
  graph_visualisation.png    top-50 PageRank subgraph visualisation

Usage:
    python scripts/graph/graph_mining.py

Dependencies:
    pip install pyspark pandas pyarrow networkx matplotlib
"""

import json
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")           # non-interactive backend — no display needed
import matplotlib.pyplot as plt
from matplotlib.patches import Patch

import networkx as nx
import pandas as pd

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, lit, coalesce,
    sum as F_sum, desc,
)
from pyspark.sql.types import (
    DoubleType, LongType, StringType,
    StructField, StructType,
)

# ── Paths ─────────────────────────────────────────────────────────────────────

ROOT       = Path(__file__).resolve().parents[2]
INPUT      = ROOT / "data_examples" / "big_data_processing" / "cleaned.parquet"
OUTPUT_DIR = ROOT / "data_examples" / "graph_mining"
TMP_DIR    = OUTPUT_DIR / "_tmp"

# ── Parameters ────────────────────────────────────────────────────────────────

DAMPING    = 0.85   # PageRank damping factor (standard value)
MAX_ITER   = 20     # PageRank iterations (sufficient for convergence at this scale)
TOP_K      = 20     # top nodes reported in pagerank_top20.csv
VIS_TOP_N  = 50     # nodes shown in the visualisation

# ── Spark schemas ─────────────────────────────────────────────────────────────

NODE_SCHEMA = StructType([
    StructField("id",   StringType(), True),
    StructField("type", StringType(), True),
])

EDGE_SCHEMA = StructType([
    StructField("src",    StringType(), True),
    StructField("dst",    StringType(), True),
    StructField("weight", LongType(),   True),
])

RANK_SCHEMA = StructType([
    StructField("id",   StringType(), True),
    StructField("rank", DoubleType(), True),
])

# ── Graph construction (pandas) ───────────────────────────────────────────────

def build_graph_pandas() -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Reads cleaned.parquet and constructs the bipartite sensor–aircraft graph.

    Prefixes:
      S_ <sensorSerialNumber>  — ground receiver node
      A_ <ICAO>                — aircraft node

    Edges are directed: S_xxx -> A_yyy, weighted by message count.
    Rows where ICAO is null are dropped (no aircraft identity available).
    """
    print(f"[graph] Loading {INPUT.name} ...")
    df = pd.read_parquet(str(INPUT))
    df = df.dropna(subset=["ICAO"])
    print(f"[graph] {len(df):,} rows after dropping null ICAO")

    df["src"] = "S_" + df["sensorSerialNumber"].astype(str)
    df["dst"] = "A_" + df["ICAO"].str.upper().astype(str)  # normalise ICAO case

    edges = (
        df.groupby(["src", "dst"], sort=False)
        .size()
        .reset_index(name="weight")          # count all rows, not just non-null RSSI
    )

    sensors  = df[["src"]].drop_duplicates().rename(columns={"src": "id"})
    sensors["type"] = "sensor"
    aircraft = df[["dst"]].drop_duplicates().rename(columns={"dst": "id"})
    aircraft["type"] = "aircraft"
    nodes = pd.concat([sensors, aircraft], ignore_index=True)

    return nodes, edges


# ── Spark helpers ─────────────────────────────────────────────────────────────

def build_spark() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName("ADS-B Graph Mining")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def pandas_to_spark(spark: SparkSession, pdf: pd.DataFrame,
                    schema: StructType, name: str):
    """
    Write a pandas DataFrame to a temp JSONL file and read it back as a
    native JVM Spark DataFrame.  This avoids creating a Python-backed RDD
    (which would require Python worker processes and crashes on
    Python 3.14 / Windows due to socket finalisation changes).
    """
    TMP_DIR.mkdir(parents=True, exist_ok=True)
    path = TMP_DIR / f"{name}.jsonl"
    pdf.to_json(str(path), orient="records", lines=True)
    return spark.read.schema(schema).json(path.as_uri())


# ── PageRank ──────────────────────────────────────────────────────────────────

def compute_pagerank(spark: SparkSession,
                     nodes_sdf, edges_sdf,
                     num_iter: int = MAX_ITER,
                     damping: float = DAMPING):
    """
    Iterative PageRank using PySpark DataFrame operations.

    All transformations use built-in Spark SQL functions (col, lit, count,
    sum, coalesce) — these execute entirely in the JVM without Python
    worker processes.

    Lineage is broken after every iteration by collecting results via the
    py4j gateway and writing a fresh JSONL file, which is re-read as a new
    native JVM DataFrame.  This prevents Spark from building an unbounded
    execution plan over 20 iterations.
    """
    n = nodes_sdf.count()
    print(f"[graph] PageRank: {n:,} nodes | {num_iter} iterations | "
          f"damping={damping}")

    # Initialise rank = 1 / N for every node
    ranks = nodes_sdf.select("id").withColumn("rank", lit(1.0 / n))

    # Pre-compute out-degree and cache (stable, reused every iteration)
    out_deg = (
        edges_sdf.groupBy("src")
        .agg(count("*").alias("out_deg"))
    )
    edges_with_deg = edges_sdf.join(out_deg, "src").cache()

    for i in range(num_iter):
        contribs = (
            edges_with_deg
            .join(
                ranks.select(col("id").alias("src"),
                             col("rank").alias("src_rank")),
                "src",
            )
            .withColumn("contrib", col("src_rank") / col("out_deg"))
            .groupBy("dst")
            .agg(F_sum("contrib").alias("contrib_sum"))
        )

        new_ranks = (
            nodes_sdf.select("id")
            .join(
                contribs.select(col("dst").alias("id"), "contrib_sum"),
                "id", "left",
            )
            .withColumn(
                "rank",
                lit((1.0 - damping) / n)
                + lit(damping) * coalesce(col("contrib_sum"), lit(0.0)),
            )
            .select("id", "rank")
        )

        # Break lineage: collect -> pandas -> JSONL -> new native DataFrame
        rows = new_ranks.collect()
        rank_pdf = pd.DataFrame([r.asDict() for r in rows])
        tmp_path = TMP_DIR / f"ranks_{i:02d}.jsonl"
        rank_pdf.to_json(str(tmp_path), orient="records", lines=True)
        ranks = spark.read.schema(RANK_SCHEMA).json(tmp_path.as_uri())

        if (i + 1) % 5 == 0 or i == num_iter - 1:
            print(f"[graph]   Iteration {i + 1:2d}/{num_iter} complete")

    return ranks


# ── Degree distribution ───────────────────────────────────────────────────────

def compute_degree_distribution(spark: SparkSession,
                                edges_sdf, nodes_sdf) -> pd.DataFrame:
    """
    Computes in-degree and out-degree for every node.
    Sensor nodes have out-degree > 0 (they send edges to aircraft).
    Aircraft nodes have in-degree > 0 (they receive edges from sensors).
    """
    out_deg = (
        edges_sdf.groupBy("src")
        .agg(count("*").alias("out_degree"))
        .select(col("src").alias("id"), "out_degree")
    )
    in_deg = (
        edges_sdf.groupBy("dst")
        .agg(count("*").alias("in_degree"))
        .select(col("dst").alias("id"), "in_degree")
    )

    degree = (
        nodes_sdf.select("id")
        .join(out_deg, "id", "left")
        .join(in_deg,  "id", "left")
        .fillna({"out_degree": 0, "in_degree": 0})
        .orderBy(desc("in_degree"))
    )

    rows = degree.collect()
    return pd.DataFrame([r.asDict() for r in rows])


# ── Community detection (NetworkX LPA) ───────────────────────────────────────

def detect_communities(edges_pdf: pd.DataFrame,
                       min_shared: int = 3) -> pd.DataFrame:
    """
    Community detection on the sensor-projection graph.

    Two sensors are connected if they received messages from at least
    min_shared common aircraft.  The edge weight is the number of shared
    aircraft.  Label Propagation (NetworkX) is then run on this 211-node
    sensor-sensor graph.

    This is more meaningful than running LPA on the bipartite graph
    directly: communities group sensors by overlapping reception areas,
    which correspond to geographic or coverage-based clusters.
    """
    # Build sensor -> set of aircraft received
    sensor_aircraft = (
        edges_pdf.groupby("src")["dst"]
        .apply(set)
        .to_dict()
    )
    sensors = list(sensor_aircraft.keys())

    G = nx.Graph()
    G.add_nodes_from(sensors)

    # Add edges between sensors that share >= min_shared aircraft
    for i, s1 in enumerate(sensors):
        for s2 in sensors[i + 1:]:
            shared = len(sensor_aircraft[s1] & sensor_aircraft[s2])
            if shared >= min_shared:
                G.add_edge(s1, s2, weight=shared)

    communities = nx.community.label_propagation_communities(G)
    records = []
    for cid, comm in enumerate(communities):
        for node in comm:
            records.append({"id": node, "community": cid})

    return pd.DataFrame(records)


# ── Visualisation ─────────────────────────────────────────────────────────────

def visualise(edges_pdf: pd.DataFrame,
              comm_pdf: pd.DataFrame,
              deg_pdf: pd.DataFrame,
              out_path: Path) -> None:
    """
    Draws the sensor-projection graph: 211 sensor nodes connected when
    they share >= 3 received aircraft.  Node size is proportional to
    out-degree (number of distinct aircraft received).  Node colour
    represents the community detected by Label Propagation.

    This is more informative than a top-K PageRank subgraph because
    aircraft nodes have no edges to each other (the graph is bipartite),
    so a top-K aircraft subgraph would be isolated nodes with no edges.
    """
    # Build sensor-sensor co-reception graph (same logic as detect_communities)
    sensor_aircraft = (
        edges_pdf.groupby("src")["dst"]
        .apply(set)
        .to_dict()
    )
    sensors = list(sensor_aircraft.keys())

    G = nx.Graph()
    G.add_nodes_from(sensors)
    for i, s1 in enumerate(sensors):
        for s2 in sensors[i + 1:]:
            shared = len(sensor_aircraft[s1] & sensor_aircraft[s2])
            if shared >= 3:
                G.add_edge(s1, s2, weight=shared)

    # Community colours
    comm_map = comm_pdf.set_index("id")["community"].to_dict() if not comm_pdf.empty else {}
    n_comm   = max(comm_map.values()) + 1 if comm_map else 1
    cmap     = matplotlib.colormaps.get_cmap("tab20")
    node_colors = [cmap((comm_map.get(n, 0) % 20) / 20) for n in G.nodes()]

    # Node size proportional to out-degree (aircraft received)
    deg_map  = deg_pdf.set_index("id")["out_degree"].to_dict() if not deg_pdf.empty else {}
    max_deg  = max(deg_map.values()) if deg_map else 1
    sizes    = [500 * (deg_map.get(n, 1) / max_deg) + 80 for n in G.nodes()]

    # Edge width proportional to shared aircraft count
    edge_weights = [G[u][v]["weight"] for u, v in G.edges()]
    max_ew   = max(edge_weights) if edge_weights else 1
    widths   = [0.3 + 2.5 * (w / max_ew) for w in edge_weights]

    pos = nx.spring_layout(G, seed=42, k=0.6, weight="weight")

    fig, ax = plt.subplots(figsize=(18, 14))

    nx.draw_networkx_nodes(G, pos, node_color=node_colors,
                           node_size=sizes, alpha=0.90, ax=ax)
    nx.draw_networkx_edges(G, pos, width=widths, alpha=0.45,
                           edge_color="#555555", ax=ax)

    # Short sensor labels (show only serial number, not prefix)
    labels = {n: n.replace("S_", "") for n in G.nodes()}
    nx.draw_networkx_labels(G, pos, labels=labels,
                            font_size=4, font_color="#111111", ax=ax)

    ax.set_title(
        "ADS-B Ground Sensor Community Graph\n"
        "Nodes = sensors | Edge = shared aircraft reception (>= 3 common aircraft) | "
        "Colour = community (LPA) | Size = distinct aircraft received",
        fontsize=12,
    )
    ax.axis("off")
    plt.tight_layout()
    plt.savefig(str(out_path), dpi=150, bbox_inches="tight")
    plt.close()
    print(f"[graph] Visualisation saved -> {out_path.name}")


# ── Main ──────────────────────────────────────────────────────────────────────

def run() -> None:
    print("=== ADS-B Graph Mining — Task 11 ===\n")
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    TMP_DIR.mkdir(parents=True, exist_ok=True)

    # ── 1. Build graph in pandas ───────────────────────────────────────────
    nodes_pdf, edges_pdf = build_graph_pandas()
    n_sensors  = (nodes_pdf["type"] == "sensor").sum()
    n_aircraft = (nodes_pdf["type"] == "aircraft").sum()
    print(f"[graph] Nodes : {len(nodes_pdf):,}  "
          f"(sensors: {n_sensors}, aircraft: {n_aircraft})")
    print(f"[graph] Edges : {len(edges_pdf):,}  (directed, sensor -> aircraft)")
    print(f"[graph] Weight range: {edges_pdf['weight'].min()} - "
          f"{edges_pdf['weight'].max()} messages/edge\n")

    edges_pdf.to_csv(OUTPUT_DIR / "edges.csv", index=False)
    nodes_pdf.to_csv(OUTPUT_DIR / "nodes.csv", index=False)

    # ── 2. Spark session ───────────────────────────────────────────────────
    spark = build_spark()
    print("[graph] Spark session started (local mode).\n")

    # ── 3. Native JVM DataFrames ───────────────────────────────────────────
    nodes_sdf = pandas_to_spark(spark, nodes_pdf, NODE_SCHEMA, "nodes")
    edges_sdf = pandas_to_spark(spark, edges_pdf, EDGE_SCHEMA, "edges")

    # ── 4. PageRank ────────────────────────────────────────────────────────
    print("[graph] Computing PageRank ...")
    ranks_sdf = compute_pagerank(spark, nodes_sdf, edges_sdf)
    rank_rows = ranks_sdf.collect()
    ranks_pdf = pd.DataFrame([r.asDict() for r in rank_rows])
    ranks_pdf = ranks_pdf.merge(nodes_pdf, on="id", how="left")
    ranks_pdf = ranks_pdf.sort_values("rank", ascending=False).reset_index(drop=True)
    ranks_pdf["rank_position"] = ranks_pdf.index + 1
    ranks_pdf.to_csv(OUTPUT_DIR / "pagerank_all.csv", index=False)

    top20 = ranks_pdf.head(TOP_K).copy()
    top20.to_csv(OUTPUT_DIR / "pagerank_top20.csv", index=False)

    print(f"\n[graph] Top-5 nodes by PageRank:")
    for _, row in top20.head(5).iterrows():
        print(f"  #{int(row['rank_position']):2d}  {row['id']:<30}  "
              f"type={row['type']:<8}  score={row['rank']:.6f}")
    print()

    # ── 5. Degree distribution ─────────────────────────────────────────────
    print("[graph] Computing degree distribution ...")
    deg_pdf = compute_degree_distribution(spark, edges_sdf, nodes_sdf)
    deg_pdf = deg_pdf.merge(nodes_pdf, on="id", how="left")
    deg_pdf.to_csv(OUTPUT_DIR / "degree_distribution.csv", index=False)
    print(f"[graph] Max in-degree : {deg_pdf['in_degree'].max()} "
          f"(aircraft heard by most sensors)")
    print(f"[graph] Max out-degree: {deg_pdf['out_degree'].max()} "
          f"(sensor receiving most distinct aircraft)\n")

    # ── 6. Community detection ─────────────────────────────────────────────
    print("[graph] Community detection (NetworkX LPA, sensor-projection graph) ...")
    comm_pdf = detect_communities(edges_pdf, min_shared=3)
    comm_pdf.to_csv(OUTPUT_DIR / "community_assignments.csv", index=False)
    n_comm = comm_pdf["community"].nunique()
    print(f"[graph] Communities detected: {n_comm} sensor clusters\n")

    # ── 7. Visualisation ───────────────────────────────────────────────────
    print("[graph] Generating visualisation ...")
    visualise(edges_pdf, comm_pdf, deg_pdf,
              OUTPUT_DIR / "graph_visualisation.png")

    spark.stop()

    # ── Summary ────────────────────────────────────────────────────────────
    print("\n=== Summary ===")
    print(f"Nodes                : {len(nodes_pdf):,}  "
          f"({n_sensors} sensors + {n_aircraft:,} aircraft)")
    print(f"Edges                : {len(edges_pdf):,}  (directed, sensor -> aircraft)")
    print(f"Top PageRank node    : {top20.iloc[0]['id']}  "
          f"(score {top20.iloc[0]['rank']:.6f}, type={top20.iloc[0]['type']})")
    print(f"Sensor communities   : {comm_pdf['community'].nunique()}")
    print(f"Output directory     : {OUTPUT_DIR}")


if __name__ == "__main__":
    run()
