# VoltStream Medallion Lakehouse — Project Plan

**Project Path:** `C:\Users\srira\Documents\Projects\voltstream-medallion-lakehouse`  
**Target Domain:** Enterprise EV Charging, Fleet Energy & Retail Transactions Lakehouse  
**Active Model Strategy:** Single-Model Mode (`Gemini 4 Hydrogen`) across all phases  
**Last Updated:** 2026-12-02

---

## 1. Executive Summary & Problem Statement

Modern Data Engineering interviews test far more than moving rows from A to B. Interviewers evaluate how an engineer handles **data skew**, **late-arriving out-of-order events**, **Change Data Capture (CDC) & SCD Type 2**, **schema drift**, **ANSI casting failures**, **small-file fragmentation**, **idempotency**, and **cross-layer data quality reconciliation** under real platform constraints.

**VoltStream Medallion Lakehouse** is an end-to-end, production-grade Data Engineering platform built to run **dual-runtime**:
1. **Locally on Windows** (`Python 3.12` + `PySpark` + `Delta Lake` + `pytest`) using local storage (and optional Google Drive Desktop / API landing sync) for deterministic testing, skew benchmarking, and rapid iteration without consuming cloud quotas.
2. **In Databricks Free Edition** (`Serverless Compute / Spark Connect`, `Unity Catalog Volumes`, `Managed Delta Tables`, `Liquid Clustering`, `Lakeflow Jobs`, `SQL Warehouse 2X-Small`) using thin orchestration notebooks synced via Git Folders.

Because no pre-existing source database exists, the project includes a deterministic **Synthetic Enterprise Data & Chaos Generator** that emits multi-day batch + streaming-style landing payloads containing realistic production faults (Zipfian + `NULL` hot-key skew, multi-op CDC logs, late-arriving offline station logs, schema evolution, duplicate events, and corrupt records).

---

## 2. High-Level Architecture Diagram

### Mermaid Overview

```mermaid
flowchart LR
    subgraph SRC["Synthetic Data & Chaos Generator (Python)"]
        G1["Batch 1: Baseline"]
        G2["Batch 2: Skew + CDC + Late Events"]
        G3["Batch 3: Schema Drift + Corrupt Rows + Small Files"]
    end

    subgraph EXT["External Storage (Local / Google Drive)"]
        GD["Google Drive / Local Raw Landing"]
    end

    subgraph UC["Databricks Free Edition UC / Local Delta Lake"]
        VOL["UC Volume / Local Raw Staging"]
        BRZ["Bronze Layer\n(Append-Only + Audit + Rescued Raw)"]
        QUA["Quarantine / DLQ\n(ANSI Cast & Schema Failures)"]
        SLV["Silver Layer\n(Deduped, CDC/SCD2 MERGE, Watermarked)"]
        META["Control Tables\n(Watermarks, DQ Audit, Skew Metrics)"]
        GLD["Gold Layer\n(Star Schema & OBT Marts + Liquid Clustering)"]
    end

    subgraph CONSUME["Consumption & Verification"]
        SQL["Databricks SQL / DuckDB / BI Views"]
        TST["Pytest Integration & Idempotency Suite"]
    end

    SRC --> GD --> VOL
    VOL -->|"ELT Ingest"| BRZ
    BRZ -->|"ANSI-Safe Validate"| QUA
    BRZ -->|"ETL Transform + Dedupe + CDC/SCD2"| SLV
    SLV -->|"Skew-Optimized Joins + Aggs"| GLD
    BRZ & SLV & GLD --> META
    GLD --> SQL
    SLV & GLD & QUA --> TST
```

### ASCII Flow

```text
[Synthetic Generator (Batches 1..N + Skew + Faults)]
        │
        ▼
[Local Storage / Google Drive Raw Landing]  ──(Upload / Sync)──► [UC Volume: /Volumes/workspace/default/raw_landing]
                                                                          │
                                                                 (1. ELT Raw Ingest)
                                                                          ▼
                                                  [Bronze Delta: raw_sessions, raw_cdc_customers, raw_stations]
                                                          │                                  │
                                           (Valid / try_cast OK)                 (Malformed / Rule Failure)
                                                          │                                  ▼
                                                          │                   [Quarantine Delta: dlq_records]
                                                          ▼
                                 [Silver Delta: silver_sessions, dim_customers_scd2, dim_stations]
                                    • Intra-batch deduplication (ROW_NUMBER)
                                    • CDC (I/U/D) & SCD Type 2 MERGE INTO
                                    • Watermark + Lookback for Late-Arriving Events
                                    • Serverless-Safe Skew Mitigation (BHJ / AQE / DF Salting)
                                                          │
                                                (DQ & Reconciliation Gate)
                                                          │
                                                          ▼
                                 [Gold Delta Marts: fact_sessions, gold_daily_kpis, gold_fleet_sla]
                                    • OPTIMIZE + Liquid Clustering (CLUSTER BY)
                                    • Partition / File-Count & Query Scan Benchmarks
```

---

## 3. Locked-In Decisions & Technology Stack

| Layer / Concern | Choice | Rationale & Constraints Addressed |
| :--- | :--- | :--- |
| **Compute (Cloud)** | Databricks Free Edition (Serverless / Spark Connect) | Zero-cost cloud Lakehouse with Unity Catalog & Delta Lake. Code must avoid `.rdd`, `.cache()`, `.persist()`, and handle **ANSI SQL mode ON by default**. |
| **Compute (Local)** | Python 3.12 + PySpark + `delta-spark` | Verified Python 3.12.9, `uv`, `git`, `winget` locally; Docker is not installed. Phase 1 installs/configures JDK 17 + `venv` so all Spark/Delta logic runs and tests deterministically offline. |
| **Raw Landing Storage** | Local Landing (`data/landing/`) + Google Drive Sync Bridge | Databricks Free Edition blocks unrestricted outbound internet & legacy DBFS cloud mounts; staging via Google Drive -> Local -> Databricks UC Volume (or Catalog UI upload) works 100% reliably. |
| **Table Format** | Delta Lake (ACID, Time Travel, `MERGE INTO`, CDF, Liquid Clustering) | Industry standard for Medallion pipelines, CDC/SCD2, schema evolution (`mergeSchema`), and small-file compaction (`OPTIMIZE` / `VACUUM`). |
| **Skew Strategy** | Multi-strategy Lab: Baseline vs. Broadcast vs. AQE vs. Pure-DF Salting + `NULL` Isolation | Pure DataFrame salting (`rand()` + `explode(sequence())`) works on **both** local Spark and Databricks Serverless Spark Connect without `.rdd`. |
| **Orchestration** | Modular `src/` packages + Thin Databricks Notebooks + Lakeflow 5-Task Workflow | Keeps business logic testable via `pytest`, while notebooks stay thin entrypoints respecting Free Edition's 5-concurrent-task job cap. |
| **Quality & Contracts** | Built-in PySpark DQ Engine + Cross-Layer Reconciliation | Enforces `Bronze == Silver Valid + Deduped + Quarantine` invariants and blocks Gold promotion on critical failures. |

---

## 4. Differentiator & Quality Strategy

- **Market-Realistic DE Scenarios (Not Toy CSVs):** Explicitly simulates and solves the exact failure modes interviewers ask about: 80/20 + `NULL` hot-key skew, out-of-order CDC deletes/updates, 3-day late-arriving telemetry, ANSI cast crashes, small-file explosions, and non-idempotent re-runs.
- **Quantitative Proof Over Hand-Waving:** Every optimization produces measurable telemetry JSON/Markdown reports (partition min/median/p95/max skew ratios, shuffle bytes/execution time comparisons, pre/post `OPTIMIZE` file counts).
- **Engineering Discipline:** Clean separation (`src/` core library vs. thin `notebooks/` & `scripts/`), dual-mode config (`local` vs. `databricks`), zero hardcoded secrets, full unit + integration + idempotency `pytest` coverage.
- **Documentation Depth:** Every phase outputs an agent handoff (`documentation/handoffs/`), a plain-English explanation (`documentation/explanation/`), and culminates in `documentation/COMPREHENSIVE_WHY_HOW_GUIDE.md`.

---

## 5. Phase-by-Phase Roadmap

| Phase | Title | Core Goal | Key Success Criteria |
| :--- | :--- | :--- | :--- |
| **Phase 0** | Architecture, Directory Structure & Planning Docs | Lock architecture, schemas, conventions, and checklist before coding. | `project_plan.md`, `system_architecture.md`, `task_checklist.md`, `phase_0_handoff.md`, `phase-0.md` complete & approved. |
| **Phase 1** | Environment, Config, Synthetic Chaos Generator & Drive Bridge | Establish `venv` + JDK 17 + Spark/Delta session factory, Google Drive/local sync script, and multi-batch fault-injecting generator. | `pytest` sanity checks pass; Batches 1–3 generated with verified skew, CDC ops, late events, bad rows, and schema drift. |
| **Phase 2** | Bronze Layer, Schema Evolution, ANSI-Safe Parsing & Quarantine | Implement ELT raw ingestion, audit columns, `try_cast` validation, schema evolution, and Quarantine DLQ routing. | Raw batches land in Bronze; malformed/ANSI-violating rows route cleanly to `quarantine` with reason codes; zero pipeline crashes. |
| **Phase 3** | Silver Layer — Deduplication, CDC/SCD Type 2, Watermarking & Late Data | Build stateful watermarking, lookback windowing, intra-batch dedup, and idempotent Delta `MERGE INTO` for Fact + SCD2 Dimensions. | Re-running batches is 100% idempotent; SCD2 history preserves prior versions; 3-day late arrivals update Silver accurately. |
| **Phase 4** | Skew Mitigation Lab, Storage Optimization (`OPTIMIZE`/Liquid Clustering) & Gold Marts | Benchmark Baseline vs. BHJ vs. AQE vs. DF Salting + `NULL` isolation; optimize small files; build Gold star-schema/OBT marts + DQ reconciliation gate. | Skew benchmark proves straggler elimination; small-file count drops significantly; `Bronze = Silver + Dedup + Quarantine` reconciliation passes. |
| **Phase 5** | Databricks Free Edition Deployment Pack, E2E Suite & Master Guide | Create thin Databricks Serverless notebooks, UC Volumes + Lakeflow Job setup guide, SQL Warehouse KPI queries, full E2E verification, `README.md`, and `COMPREHENSIVE_WHY_HOW_GUIDE.md`. | Full `pytest` suite passes cleanly; Databricks Serverless static lint confirms zero `.rdd`/`.cache()` calls; final git commit created. |
