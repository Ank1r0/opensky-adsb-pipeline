# Task 11 — Graph Mining

## 1. Overview

This task constructs a directed graph from the ADS-B dataset and applies graph analytics to discover structural patterns in the sensor network and the air traffic it observes. The graph models the reception relationship between ground sensors and aircraft: a directed edge from a sensor to an aircraft means that sensor received at least one ADS-B message from that aircraft. PageRank identifies the most widely received aircraft, degree distribution characterises the asymmetry between sensor and aircraft roles, and community detection groups sensors by overlapping coverage areas.

| Property | Value |
|---|---|
| Graph type | Directed, weighted, bipartite |
| Nodes | 54,731 (211 sensors + 54,520 aircraft) |
| Edges | 62,747 (unique sensor–aircraft pairs) |
| Edge weight | Number of ADS-B messages received |
| Weight range | 1 – 397 messages per edge |
| Average weight | 9.89 messages per edge |
| Analytics framework | PySpark (PageRank, degree distribution) + NetworkX (community detection, visualisation) |
| Output | `data_examples/graph_mining/` |

---

## 2. Graph construction

### 2.1 Node and edge definitions

The graph is bipartite: it contains two disjoint sets of nodes.

| Node type | Source field | Prefix | Count |
|---|---|---|---|
| Ground sensor | `sensorSerialNumber` | `S_` | 211 |
| Aircraft | `ICAO` (hex, uppercased) | `A_` | 54,520 |

**Edges** are directed from sensor to aircraft:

```
S_<sensorSerialNumber>  -->  A_<ICAO>
```

One edge exists per unique sensor–aircraft pair. The edge weight is the total number of ADS-B messages that sensor received from that aircraft across the entire dataset.

Rows where `ICAO` is null (1,065 rows, 0.17% of the dataset) are excluded — no aircraft identity can be assigned to these messages.

### 2.2 Why this graph structure

The ADS-B dataset is tabular sensor data with no natural user–user or document–document relationship. The sensor–aircraft reception relationship is the most meaningful relational structure available:

- It directly answers the project's research question about sensor network reliability: sensors that appear in many edges are active receivers; sensors that share many aircraft with other sensors are geographically co-located or have overlapping coverage.
- PageRank on this directed graph ranks aircraft by how broadly they are received across the sensor network — a direct measure of their visibility to the OpenSky infrastructure.
- Community detection on the sensor projection reveals geographic clusters of co-located or coverage-overlapping receivers.

### 2.3 Construction logic

```python
# Load and clean
df = pd.read_parquet("cleaned.parquet").dropna(subset=["ICAO"])
df["src"] = "S_" + df["sensorSerialNumber"].astype(str)
df["dst"] = "A_" + df["ICAO"].str.upper()

# Aggregate to one edge per unique pair
edges = df.groupby(["src", "dst"]).size().reset_index(name="weight")
```

All construction is implemented in `scripts/graph/graph_mining.py` and is fully reproducible from a single command.

### 2.4 Tool choice: PySpark + NetworkX

| Step | Tool | Justification |
|---|---|---|
| Graph construction | pandas | Edge aggregation from 620 K rows; fits in memory |
| PageRank | PySpark DataFrames | Keeps the pipeline consistent with Tasks 05 and 10; scales to larger datasets without code changes |
| Degree distribution | PySpark DataFrames | Same as above; groupBy/agg runs entirely in the JVM |
| Community detection | NetworkX | Operates on the 211-node sensor projection graph, which fits in memory; GraphFrames LPA would require a Spark 4.x compatible JAR that does not yet exist |
| Visualisation | NetworkX + matplotlib | Standard graph visualisation; renders the sensor community graph as a static image |

**Note on GraphFrames:** GraphFrames does not publish a Spark 4.x compatible JAR. PageRank and degree distribution are therefore implemented directly using iterative PySpark DataFrame operations, which use only built-in Spark SQL functions and execute entirely in the JVM — consistent with the Python 3.14 / Windows compatibility approach established in Task 10.

---

## 3. PageRank

### 3.1 Algorithm and parameters

| Parameter | Value |
|---|---|
| Algorithm | Iterative PageRank (PySpark DataFrame implementation) |
| Damping factor | 0.85 (standard value from Brin & Page 1998) |
| Iterations | 20 |
| Initialisation | Uniform: rank = 1 / N for all nodes |
| Convergence | Fixed-iteration (20 iterations is sufficient for graphs of this density) |

The damping factor of 0.85 means that at each step, a random walker follows an outgoing edge with probability 0.85 and teleports to a random node with probability 0.15. This prevents rank sinks (nodes with no outgoing edges, such as aircraft in this graph) from absorbing all rank.

Lineage is broken after each iteration by collecting results via the py4j gateway and writing a fresh JSONL file, which prevents Spark from building an unbounded execution plan over 20 iterations.

### 3.2 Top-20 nodes by PageRank

| Rank | Node ID | Type | PageRank score |
|---|---|---|---|
| 1 | A_000000 | aircraft | 0.000006 |
| 2 | A_A4F2EE | aircraft | 0.000005 |
| 3 | A_3965A4 | aircraft | 0.000005 |
| 4 | A_8A03A6 | aircraft | 0.000005 |
| 5 | A_0AC32A | aircraft | 0.000005 |
| 6 | A_0D0822 | aircraft | 0.000005 |
| 7 | A_7C19CD | aircraft | 0.000005 |
| 8 | A_800733 | aircraft | 0.000004 |
| 9 | A_424322 | aircraft | 0.000004 |
| 10 | A_4CAA9B | aircraft | 0.000004 |
| 11 | A_49D01E | aircraft | 0.000004 |
| 12 | A_400803 | aircraft | 0.000004 |
| 13 | A_461F6C | aircraft | 0.000004 |
| 14 | A_899000 | aircraft | 0.000004 |
| 15 | A_48520D | aircraft | 0.000004 |
| 16 | A_405BFE | aircraft | 0.000004 |
| 17 | A_A0CE85 | aircraft | 0.000004 |
| 18 | A_ABD9D9 | aircraft | 0.000004 |
| 19 | A_3C6503 | aircraft | 0.000004 |
| 20 | A_47340E | aircraft | 0.000004 |

Full results: `data_examples/graph_mining/pagerank_top20.csv`

### 3.3 Business interpretation

All top-20 nodes are aircraft. This is expected: in a directed sensor-to-aircraft graph, aircraft accumulate rank from every sensor that receives them. A sensor has no incoming edges and therefore cannot accumulate rank from other nodes.

**High PageRank = widely received aircraft.** The top-ranked aircraft (`A_000000`, in-degree 38) was received by 38 distinct ground sensors — the highest in the dataset. These are aircraft that were either in the air for a long portion of the capture window, flew at high altitude (maximising line-of-sight to many sensors), or passed through a densely instrumented region of the OpenSky network.

In an operational context, consistently high-PageRank aircraft are the most visible to the sensor network. A sudden drop in their PageRank across streaming windows (as computed in Task 10) would indicate either a change in flight behaviour or degradation of the sensor coverage in their flight corridor.

The uniform distribution of scores (all top-20 nodes have scores between 0.000004 and 0.000006) reflects the 4.56-second capture window of the dataset: no single aircraft had time to accumulate dramatically more rank than its peers.

---

## 4. Additional metric — degree distribution

### 4.1 Results

| Metric | Value | Node |
|---|---|---|
| Max in-degree | 38 | A_000000 (aircraft heard by 38 sensors) |
| Max out-degree | 6,390 | S_820995539 (sensor receiving 6,390 distinct aircraft) |
| Avg in-degree (aircraft) | 1.15 | Most aircraft heard by only 1 sensor |
| Avg out-degree (sensors) | 297.38 | Average sensor receives 297 distinct aircraft |

**Top 5 aircraft by in-degree (most widely received):**

| Node | In-degree | Interpretation |
|---|---|---|
| A_000000 | 38 | Received by 38 sensors — most visible aircraft |
| A_47340E | 29 | Received by 29 sensors |
| A_461F6C | 27 | Received by 27 sensors |
| A_899000 | 27 | Received by 27 sensors |
| A_3C6490 | 26 | Received by 26 sensors |

**Top 5 sensors by out-degree (widest aircraft coverage):**

| Node | Out-degree | Interpretation |
|---|---|---|
| S_820995539 | 6,390 | Received 6,390 distinct aircraft — broadest coverage |
| S_699700118 | 4,693 | Second broadest coverage |
| S_-630188062 | 4,191 | Third broadest coverage |
| S_80694153 | 4,023 | |
| S_83748907 | 3,993 | |

Full results: `data_examples/graph_mining/degree_distribution.csv`

### 4.2 Interpretation

The degree distribution reveals a strongly asymmetric network:

- **Aircraft in-degree is highly skewed.** The average aircraft is heard by only 1.15 sensors (most aircraft are in the reception range of a single ground station), but a small number of aircraft are heard by up to 38 sensors simultaneously. These are high-altitude aircraft flying over densely instrumented regions such as central Europe.

- **Sensor out-degree varies by two orders of magnitude.** The top sensor (S_820995539) receives 6,390 distinct aircraft — 21 times more than the average sensor (297 aircraft). This reflects geographic position: sensors at high-altitude locations or in high-traffic corridors observe far more aircraft than sensors at the edge of the network.

- The combination of high in-degree and high PageRank (A_000000 is top in both) confirms that these metrics agree: aircraft that are visible to many sensors rank highly under both measures.

---

## 5. Community detection

### 5.1 Approach — sensor projection graph

Community detection is applied to the **sensor projection graph**, not to the full bipartite graph. Two sensors are connected in the projection if they received messages from at least 3 common aircraft. The edge weight is the number of shared aircraft. Label Propagation (NetworkX `label_propagation_communities`) is then run on this 211-node undirected graph.

This approach is chosen because:
- Running LPA on the bipartite graph directly would group sensors with aircraft, producing communities that mix node types with no geographic meaning.
- The sensor projection captures geographic co-location: sensors that share many received aircraft tend to be in the same region or have overlapping coverage areas.
- At 211 nodes, the projection fits comfortably in memory and does not require a distributed framework.

### 5.2 Results

| Metric | Value |
|---|---|
| Sensors in projection graph | 211 |
| Communities detected | 51 |
| Largest community | 128 sensors (community 0) |
| Second largest | 8 sensors (community 16) |
| Third largest | 7 sensors (community 8) |
| Communities of size 1 | 31 (isolated sensors with fewer than 3 shared aircraft with any peer) |

Full results: `data_examples/graph_mining/community_assignments.csv`

### 5.3 Interpretation

The dominant community (128 of 211 sensors) represents the core European OpenSky network — a densely interconnected group of sensors that share large numbers of received aircraft because they observe the same high-altitude traffic over central Europe. The 31 isolated sensors are peripheral receivers at the edge of the network that have few or no neighbours sharing their reception area — consistent with sensors in low-traffic regions or at the geographic boundary of the dataset's capture area.

The 20 smaller communities (sizes 2–8) likely correspond to regional sub-clusters: sensors in the same country or along the same flight corridor that share a distinct subset of aircraft not widely received by the main European cluster.

---

## 6. Visualisation

**File:** `data_examples/graph_mining/graph_visualisation.png`

The visualisation shows the **sensor community graph**: 211 sensor nodes connected by edges where two sensors share at least 3 commonly received aircraft. Node colour represents the community assigned by Label Propagation. Node size is proportional to the sensor's out-degree (number of distinct aircraft received). Edge width is proportional to the number of shared aircraft between the two sensors.

The top-K PageRank subgraph was not used for visualisation because the top-ranked nodes are all aircraft, which have no edges to each other in the bipartite graph (edges only go from sensors to aircraft). Plotting 50 aircraft with zero inter-edges produces an uninformative ring of isolated nodes. The sensor community graph is the structure that shows meaningful connectivity and is directly linked to the community detection result.

---

## 7. Output files

All outputs are written to `data_examples/graph_mining/`:

| File | Description |
|---|---|
| `nodes.csv` | All 54,731 nodes with type label (sensor / aircraft) |
| `edges.csv` | All 62,747 directed edges with weight (message count) |
| `pagerank_top20.csv` | Top-20 nodes by PageRank score with rank position and node type |
| `pagerank_all.csv` | PageRank scores for all nodes |
| `degree_distribution.csv` | In-degree and out-degree for all nodes |
| `community_assignments.csv` | Community label for each sensor (211 rows) |
| `graph_visualisation.png` | Sensor community graph visualisation |

---

## 8. How to run

### Prerequisites

```
pip install pyspark pandas pyarrow networkx matplotlib
```

The input file must exist at:

```
data_examples/big_data_processing/cleaned.parquet
```

### Run

```
python scripts/graph/graph_mining.py
```

No Kafka, no Docker, no additional configuration required. The script runs entirely locally. Expected runtime: approximately 3–5 minutes (dominated by 20 PageRank iterations, each collecting 54,731 rows via the py4j gateway).

### Expected output

```
=== ADS-B Graph Mining - Task 11 ===

[graph] Loading cleaned.parquet ...
[graph] 620,375 rows after dropping null ICAO
[graph] Nodes : 54,731  (sensors: 211, aircraft: 54,520)
[graph] Edges : 62,747  (directed, sensor -> aircraft)
[graph] Weight range: 1 - 397 messages/edge

[graph] Spark session started (local mode).

[graph] Computing PageRank ...
[graph] PageRank: 54,731 nodes | 20 iterations | damping=0.85
[graph]   Iteration  5/20 complete
[graph]   Iteration 10/20 complete
[graph]   Iteration 15/20 complete
[graph]   Iteration 20/20 complete

[graph] Top-5 nodes by PageRank:
  # 1  A_000000   type=aircraft  score=0.000006
  # 2  A_A4F2EE   type=aircraft  score=0.000005
  # 3  A_3965A4   type=aircraft  score=0.000005
  ...

[graph] Computing degree distribution ...
[graph] Max in-degree : 38  (aircraft heard by most sensors)
[graph] Max out-degree: 6390  (sensor receiving most distinct aircraft)

[graph] Community detection (NetworkX LPA, sensor-projection graph) ...
[graph] Communities detected: 51 sensor clusters

[graph] Generating visualisation ...
[graph] Visualisation saved -> graph_visualisation.png

=== Summary ===
Nodes                : 54,731  (211 sensors + 54,520 aircraft)
Edges                : 62,747  (directed, sensor -> aircraft)
Top PageRank node    : A_000000  (score 0.000006, type=aircraft)
Sensor communities   : 51
```
