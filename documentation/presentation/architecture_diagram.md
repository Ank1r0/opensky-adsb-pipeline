# Project Architecture — Code & Data Flow

Technical view of the actual implementation: scripts (rectangles), data
artefacts (parallelograms), data stores (cylinders), and external services
(hexagons). Orchestrated by `main.py`.

```mermaid
flowchart TD
    %% ── Sources & Ingestion ──────────────────────────────────────────
    subgraph ING["Ingestion"]
        direction TB
        S3{{"OpenSky S3 / Azure Blob"}}:::svc
        SYNC["azure_storage/sync.py<br/>ensure_bz2_available"]:::code
        ACQ["data_acquisition/acquire.py<br/>extract + sample"]:::code
        AVRO[/"sample_300000.avro"/]:::data
        S3 --> SYNC --> ACQ --> AVRO
    end

    %% ── Validation & Trajectories ────────────────────────────────────
    subgraph PREP["Validation & Trajectories"]
        direction TB
        VAL["data_validation/validate.py<br/>pyModeS decode + report"]:::code
        TRAJ["data_analysis/trajectory.py<br/>CPR position decode"]:::code
        TRAJCSV[/"trajectories_sample_300000.csv"/]:::data
        TRAJ --> TRAJCSV
    end

    %% ── Processing & Storage (core hub) ──────────────────────────────
    subgraph PROC["Processing & Storage"]
        direction TB
        CLEAN["data_processing/pipeline.py<br/>fastavro + pyModeS + Spark clean"]:::core
        CLEANED[("cleaned.parquet<br/>621,440 rows")]:::store
        EDA["data_processing/eda.py<br/>correlation, dist, missing"]:::code
        EDAPNG[/"eda/*.png"/]:::data
        CLEAN --> CLEANED
        CLEAN --> EDA --> EDAPNG
    end

    %% ── Analytics & Features ─────────────────────────────────────────
    subgraph ANA["Analytics & Features"]
        direction TB
        SQL["data_processing/sql_pipeline.py<br/>5 Spark SQL queries"]:::code
        ANACSV[/"analytics/*_sample.csv"/]:::data
        FEAT["feature_engineering/pipeline.py<br/>derive + scale + PCA(15)"]:::code
        FMATRIX[("feature_matrix.parquet")]:::store
        SQL --> ANACSV
        FEAT --> FMATRIX
    end

    %% ── Machine Learning ─────────────────────────────────────────────
    subgraph ML["Machine Learning"]
        direction TB
        CLUST["clustering/pipeline.py<br/>K-Means k=3 + elbow"]:::code
        CLUSTOUT[/"cluster_*.csv / .png"/]:::data
        RECO["recommendation/pipeline.py<br/>SVD region→sensor"]:::code
        RECOOUT[/"recommendations.csv<br/>precision_at_k.csv"/]:::data
        TRAIN["streaming/train_stream_model.py<br/>K-Means pipeline (joblib)"]:::code
        MODEL[("stream_model.pkl<br/>cluster_centroids.csv")]:::store
        CLUST --> CLUSTOUT
        RECO --> RECOOUT
        TRAIN --> MODEL
    end

    %% ── Streaming ────────────────────────────────────────────────────
    subgraph STR["Streaming"]
        direction TB
        KAFKA{{"Kafka broker<br/>topic: adsb-stream"}}:::svc
        PROD["streaming/producer.py<br/>replay as live feed"]:::code
        SPARK["streaming/spark_streaming.py<br/>micro-batch + ML + windows"]:::code
        STROUT[/"all_batches.csv<br/>all_windows.csv + checkpoints"/]:::data
        PROD --> KAFKA --> SPARK --> STROUT
    end

    %% ── Graph ────────────────────────────────────────────────────────
    subgraph GR["Graph Mining"]
        direction TB
        GRAPH["graph/graph_mining.py<br/>PageRank + degree + LPA"]:::code
        GRAPHOUT[/"pagerank_top20.csv · degree · communities<br/>graph_visualisation.png"/]:::data
        GRAPH --> GRAPHOUT
    end

    %% ── Serving / BI ─────────────────────────────────────────────────
    subgraph BI["Serving & BI"]
        direction TB
        BUILD["dashboard/build_sqlite.py<br/>CSV → SQLite"]:::code
        SQLITE[("adsb_dashboard.sqlite")]:::store
        META{{"Metabase<br/>localhost:3000"}}:::svc
        BUILD --> SQLITE --> META
    end

    %% ── Flow wiring ──────────────────────────────────────────────────
    AVRO --> VAL
    AVRO --> TRAJ
    AVRO --> CLEAN

    CLEANED --> SQL
    CLEANED --> FEAT
    CLEANED --> RECO
    CLEANED --> TRAIN
    CLEANED --> PROD
    CLEANED --> GRAPH

    FMATRIX --> CLUST
    MODEL -. loaded by .-> SPARK

    ANACSV --> BUILD
    CLUSTOUT --> BUILD
    MODEL --> BUILD
    STROUT --> BUILD
    GRAPHOUT --> BUILD

    classDef svc   fill:#0A1A2F,stroke:#A78BFA,stroke-width:2px,color:#E8F0F7;
    classDef code  fill:#142A44,stroke:#38BDF8,stroke-width:1.5px,color:#E8F0F7;
    classDef data  fill:#13243B,stroke:#8AA0B6,stroke-width:1px,color:#CBD7E4;
    classDef store fill:#1B3552,stroke:#2DD4BF,stroke-width:2px,color:#E8F0F7;
    classDef core  fill:#1B3552,stroke:#2DD4BF,stroke-width:3px,color:#E8F0F7;
```

## Legend

| Shape | Meaning |
|---|---|
| Hexagon (purple) | External service — S3/Azure Blob, Kafka, Metabase |
| Rectangle (blue) | Python script / processing step |
| Cylinder (teal) | Persistent data store — Parquet, model, SQLite |
| Parallelogram (grey) | Output data files (CSV / PNG) |
| Thick teal rectangle | `cleaned.parquet` producer — the central hub |

## Key data flows

- **`cleaned.parquet` is the hub** — six independent consumers read it: SQL analytics, feature engineering, recommender, stream-model training, the Kafka producer, and graph mining.
- **Feature matrix → clustering** is the only two-hop ML chain (`feature_matrix.parquet` → `clustering/pipeline.py`).
- **The trained model is reused live** — `stream_model.pkl` is loaded by `spark_streaming.py` to label each Kafka micro-batch.
- **Everything converges at `build_sqlite.py`** — it ingests analytics, clustering, model centroids, streaming, and graph outputs into one SQLite file that Metabase serves.
- **`main.py`** runs the batch chain (ingestion → cleaning → analytics → ML → graph → SQLite build); Kafka and Metabase run as Docker services.
