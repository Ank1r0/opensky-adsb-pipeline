# Project Pipeline — Mermaid Diagram

End-to-end data flow for the OpenSky ADS-B project. Each box names the
function and the task that delivered it.

```mermaid
flowchart TD
    SRC["OpenSky Network<br/>Raw ADS-B (Avro)<br/><b>Source data</b>"]:::src

    T01["Project Proposal<br/>Dataset choice + goals<br/><b>Task 01</b>"]:::meta
    T02["Data Acquisition<br/>+ Validation + Decode<br/><b>Task 02</b>"]:::ingest
    T03["Cloud Storage (Azure Blob)<br/>+ Trajectory Reconstruction<br/><b>Task 03</b>"]:::ingest
    T04["PySpark Cleaning + EDA<br/>cleaned.parquet (621,440 rows)<br/><b>Task 04</b>"]:::core

    T05["Spark SQL Analytics<br/>Sensor performance, signal, type<br/><b>Task 05</b>"]:::analytics
    T06["Feature Engineering + PCA<br/>25 features → 15 components<br/><b>Task 06</b>"]:::ml
    T07["K-Means Clustering<br/>k=3, Silhouette 0.21<br/><b>Task 07</b>"]:::ml
    T08["SVD Recommender<br/>Region → sensor, P@5 = 0.18<br/><b>Task 08</b>"]:::ml

    T09["Kafka Stream Processing<br/>Producer / Consumer<br/><b>Task 09</b>"]:::stream
    T10["Spark Structured Streaming<br/>K-Means per micro-batch<br/><b>Task 10</b>"]:::stream
    T11["Graph Mining<br/>PageRank, degree, communities<br/><b>Task 11</b>"]:::graph
    T12["Metabase BI Dashboard<br/>6 panels (SQLite backend)<br/><b>Task 12</b>"]:::viz
    T13["Final Project Demo<br/>Slides + live walkthrough<br/><b>Task 13</b>"]:::meta

    SRC --> T01 --> T02 --> T03 --> T04

    T04 --> T05
    T04 --> T06 --> T07
    T04 --> T08
    T04 --> T10
    T04 --> T11

    T07 -. trained model .-> T10
    T09 --> T10

    T05 --> T12
    T07 --> T12
    T10 --> T12
    T11 --> T12

    T12 --> T13

    classDef src     fill:#0A1A2F,stroke:#2DD4BF,stroke-width:2px,color:#E8F0F7;
    classDef meta    fill:#142A44,stroke:#F5A623,stroke-width:1.5px,color:#E8F0F7;
    classDef ingest  fill:#142A44,stroke:#38BDF8,stroke-width:1.5px,color:#E8F0F7;
    classDef core    fill:#1B3552,stroke:#2DD4BF,stroke-width:3px,color:#E8F0F7;
    classDef analytics fill:#142A44,stroke:#38BDF8,stroke-width:1.5px,color:#E8F0F7;
    classDef ml      fill:#142A44,stroke:#2DD4BF,stroke-width:1.5px,color:#E8F0F7;
    classDef stream  fill:#142A44,stroke:#A78BFA,stroke-width:1.5px,color:#E8F0F7;
    classDef graph   fill:#142A44,stroke:#F472B6,stroke-width:1.5px,color:#E8F0F7;
    classDef viz     fill:#142A44,stroke:#F5A623,stroke-width:1.5px,color:#E8F0F7;
```

## Legend

| Colour | Stage type |
|---|---|
| Teal (thick) | Core cleaned dataset — feeds everything downstream |
| Blue | Ingestion & SQL analytics |
| Teal | Machine learning |
| Purple | Streaming |
| Pink | Graph mining |
| Amber | Visualization & project milestones |

## Reading the flow

- **Linear spine (Tasks 01–04):** proposal → acquisition → storage → cleaning. Task 04 produces `cleaned.parquet`, the single source of truth.
- **Fan-out from Task 04:** SQL analytics (05), the ML branch (06→07), the recommender (08), the streaming model training (10), and graph mining (11) all read the cleaned dataset.
- **Streaming path:** the K-Means model trained in Task 07/10 is applied live to the Kafka stream (09→10).
- **Convergence at the dashboard (Task 12):** the BI layer reads the outputs of analytics (05), clustering (07/10), and graph mining (11).
- **Task 13** presents the whole pipeline.
