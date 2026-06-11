# Task 01 — Project Proposal

## 1. Overview

This task established the team, the dataset, and the problem domain for the entire semester pipeline. For a team of 2, the deliverable is the project proposal contained in the repository root [`README.md`](../README.md). This report documents that proposal for completeness and cross-references the canonical README.

| Property | Value |
|---|---|
| Team | s22734 (solo student, counted as a team of 2) |
| Repository | `ADD-PJATK/s22734` (private) |
| Dataset | OpenSky Network — Raw Mode S / ADS-B Messages |
| Data type | Tabular (Apache Avro records) |
| Canonical proposal | Repository root `README.md` |

---

## 2. Dataset

| Property | Details |
|---|---|
| Name | OpenSky Network — Raw Mode S / ADS-B Messages |
| Origin | OpenSky Network |
| URL | https://opensky-network.org/datasets/#raw/ |
| Format | Apache Avro (schema `org.opensky.avro.v2`) |
| Licence | ODbL 1.0 |
| Capture window | 9 January 2017, 16:00 UTC (≈4.56-second snapshot) |

### 2.1 Size verification

The dataset is **tabular**, so the applicable minimum for a team of 2 is **10,000 rows**. The project comfortably exceeds this:

| Measure | Rows |
|---|---|
| Minimum required (tabular, team of 2) | 10,000 |
| Working sample (raw Avro) | 300,000 |
| Decoded and cleaned message rows | 621,440 |
| Full OpenSky source file | ~9,500,000 |

The 621,440-row figure is produced and verified by the Task 04 PySpark cleaning pipeline (`scripts/data_processing/pipeline.py`) on every run.

### 2.2 Suitability for the Big Data pipeline

The dataset is well suited to an end-to-end Big Data pipeline:

- **Volume and velocity:** hundreds of thousands of rows per short capture window, naturally replayable as a stream (Tasks 09–10).
- **Variety:** each record carries a hex-encoded raw payload that decodes into position, velocity, and identification fields, plus sensor metadata — enough structure for cleaning, feature engineering, clustering, recommendation, and graph construction.
- **Relational structure:** the sensor↔aircraft reception relationship forms a natural graph for Task 11.
- **Business relevance:** signal-strength and coverage metadata support a sensor-network reliability analysis with real operational meaning.

---

## 3. Project topic and goals

**Problem domain:** air-traffic surveillance and sensor-network analytics on crowd-sourced ADS-B data.

The project decodes raw Mode S / ADS-B transponder messages and runs them through the full Big Data lifecycle to answer questions about both the aircraft observed and the ground-sensor network that observes them. The original research questions were:

1. Can we reconstruct full flight paths from raw sensor messages?
2. What does air traffic look like over a given region and time window?
3. Which aircraft are climbing, cruising, or descending?
4. How reliable is the sensor network?
5. Can we detect anomalous flight behaviour?

As the semester progressed, the analytical emphasis shifted toward **sensor-network reliability** (questions 3–5), because the course methods — Spark SQL aggregation, clustering, streaming windows, PageRank, and BI dashboards — align most naturally with the dense numeric sensor metadata. The mapping of these questions to delivered results is tracked in the root `README.md` (Section 6) and across the Task 02–12 reports.

---

## 4. Deliverable cross-reference

| Task 01 requirement | Where satisfied |
|---|---|
| Repository in ADD-PJATK, private, correct naming | `ADD-PJATK/s22734` |
| Dataset identification (name, origin, URL) | README §8, this report §2 |
| Size verification (≥ 10,000 tabular rows) | README §8 note, this report §2.1 |
| Project/topic area and high-level goals | README §1 and §6, this report §3 |

GitHub Project Epics are not required for a team of 2 (Task 01 §5.1).
