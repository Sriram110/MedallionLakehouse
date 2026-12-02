# VoltStream Medallion Lakehouse — Task Checklist & Execution Protocol

**Project Path:** `C:\Users\srira\Documents\Projects\voltstream-medallion-lakehouse`  
**Strategy:** Single-Model Mode (`Gemini 4 Hydrogen`)  
**Last Updated:** 2026-12-02

---

## Status Legend

- `[ ]` To Do
- `[/]` In Progress
- `[x]` Completed (verified after final edit)

---

## Model Roster & Phase → Model Assignment Table

| Model Name | Role in Project |
| :--- | :--- |
| **`Gemini 4 Hydrogen`** | Sole Lead Architect & Engineer (all phases: planning, Spark/Delta pipelines, skew engine, Databricks notebooks, tests, and documentation) |

| Phase | Title | Assigned Model | Status |
| :--- | :--- | :--- | :--- |
| **Phase 0** | Architecture, Directory Structure & Planning Docs | `Gemini 4 Hydrogen` | `[x]` Completed |
| **Phase 1** | Environment, Config, Synthetic Chaos Generator & Drive Bridge | `Gemini 4 Hydrogen` | `[x]` Completed |
| **Phase 2** | Bronze Layer, Schema Evolution, ANSI-Safe Parsing & Quarantine | `Gemini 4 Hydrogen` | `[x]` Completed |
| **Phase 3** | Silver Layer — Deduplication, CDC/SCD Type 2, Watermarking & Late Data | `Gemini 4 Hydrogen` | `[x]` Completed |
| **Phase 4** | Skew Mitigation Lab, Storage Optimization & Gold Marts + DQ Gate | `Gemini 4 Hydrogen` | `[x]` Completed |
| **Phase 5** | Databricks Free Edition Deployment Pack, E2E Suite & Master Guide | `Gemini 4 Hydrogen` | `[x]` Completed |

---

## Model Handoff Protocol

Before starting ANY phase or sub-section, check the **Phase → Model Assignment Table**:
- In **Single-Model Mode (`Gemini 4 Hydrogen`)**, consecutive phases stay assigned to `Gemini 4 Hydrogen`, so execution proceeds cleanly after completing each phase's Verification Gate and both mandatory per-phase docs.
- If a different model is ever assigned to an upcoming phase/section, **STOP** immediately after closing the previous phase and output:

```text
🔄 MODEL SWITCH RECOMMENDED
━━━━━━━━━━━━━━━━━━━━━━━━━━
✅ Completed: [current phase/section]
➡️ Next up: [upcoming phase/section]
🤖 Switch to: [recommended model name]
📝 Reason: [why this model fits the upcoming tasks]
```

---

## Phase Handoff & Explanation Document Protocol

After completing **every phase** (including Phase 0), create **both** documents before starting the next phase:

1. **Agent-to-Agent Technical Briefing:** `documentation/handoffs/phase_<X>_handoff.md`
   - Required sections: *What Was Built*, *Key Files Created / Modified*, *Architecture Decisions Made*, *How Things Connect* (including `# TODO Phase Y:` markers), *Database / Schema / Artifact State*, *Environment / Config*, *Known Issues / Incomplete Items*, *What the Next Phase Needs to Know*, *How to Verify This Phase Works* (exact runnable commands + observed output).
2. **Beginner-Friendly Deep-Dive:** `documentation/explanation/phase-<X>.md`
   - Required sections: *Summary of Previous Phase*, *What Was Done (Plain English)*, *Why It Was Done*, *Key Concepts Explained*, *Step-by-Step Conceptual Walkthrough*.
3. **Final Phase Synthesis:** `documentation/COMPREHENSIVE_WHY_HOW_GUIDE.md` in Phase 5.

---

## Phase 0 — Architecture, Directory Structure & Planning Docs
**Assigned Model:** `Gemini 4 Hydrogen`  
**Goal:** Establish project folder, architecture design, Medallion schemas, Serverless-safe guardrails, and phase checklist before writing application code.

- [x] `0.1` Verify target project directory (`C:\Users\srira\Documents\Projects\voltstream-medallion-lakehouse`) and local Windows toolchain (`Python 3.12`, `uv`, `git`, `winget`, `java` check).
- [x] `0.2` Create `documentation/project_plan.md` covering Executive Summary, Mermaid/ASCII architecture, locked-in stack decisions, quality strategy, and Phase 0–5 roadmap.
- [x] `0.3` Create `documentation/system_architecture.md` covering directory tree, Databricks Free Edition Serverless invariants, ETL vs. ELT boundaries, full Medallion schemas, watermark state machine, CDC/SCD2 merge algorithm, Serverless-safe skew algorithms, storage compaction, and cross-layer reconciliation math.
- [x] `0.4` Create `documentation/task_checklist.md` with model roster, assignment table, handoff rules, and granular file-level phases.
- [x] `0.5` Write `documentation/handoffs/phase_0_handoff.md` and `documentation/explanation/phase-0.md`.
- [x] `0.6` **RUN / VERIFY:** Confirm all 5 Phase 0 files exist on disk and present architecture + checklist for user approval before Phase 1 coding begins.

**Success Criteria:** All planning docs exist, contain zero stubs/contradictions, and are approved by the user.

---

## Phase 1 — Environment, Config, Synthetic Chaos Generator & Google Drive Bridge
**Assigned Model:** `Gemini 4 Hydrogen`  
**Goal:** Configure isolated Python + JDK 17 + PySpark/Delta runtime, Git initialization, configuration loader, Google Drive/local landing bridge, and deterministic Batches 1–3 synthetic generator.

- [x] `1.1` Install/configure JDK 17 (required locally by PySpark on Windows) and `winutils`/Hadoop config if required on Windows; initialize Python `.venv` via `uv` with `pyspark`, `delta-spark`, `pytest`, `pydantic-settings`, `python-dotenv`, `pandas`, `pyarrow`.
- [x] `1.2` Initialize Git (`main` branch), create `.gitignore` (ignoring `.env`, `.venv/`, `data/`, `*.parquet`, `*.delta`, `__pycache__/`), `.env.example`, `pyproject.toml`, `requirements.txt`, and scaffold package directories under `src/voltstream/`.
- [x] `1.3` Implement `src/voltstream/config.py` (typed settings supporting `RUNTIME_MODE=local|databricks`, Unity Catalog catalog/schema/volume names, local landing & Delta paths, lookback hours, salt factor) and `src/voltstream/spark_session.py` (Serverless-safe SparkSession builder with Delta Lake + AQE toggles + Windows Hadoop shim).
- [x] `1.4` Implement `src/voltstream/generator/synthetic_chaos.py` and `scripts/generate_batches.py` producing 3 realistic incremental batches:
  - **Batch 1 (Baseline):** Clean `stations_dim`, initial `customers_cdc` (`I`), baseline `charging_sessions`.
  - **Batch 2 (Skew + CDC + Late Events):** Heavy Zipfian + `NULL` hot-key skew (80% volume on top 3 fleet IDs + NULL guests), multi-op CDC (`I`/`U`/`D` with multiple sequence updates per key), duplicate `session_id`s, and late-arriving sessions from Batch 1 dates.
  - **Batch 3 (Schema Drift + Corrupt Rows + Small Files):** New columns (`promo_code`, `grid_carbon_g_per_kwh`), malformed numeric/timestamp strings (to test ANSI SQL trap), negative/null PK rows, and fragmented multi-part output simulating small files.
- [x] `1.5` Implement `scripts/drive_sync.py` supporting Google Drive Desktop sync (`G:\My Drive\...` or custom `GDRIVE_SYNC_DIR`) + public/folder staging into `data/landing/` and optional Databricks UC Volume staging commands.
- [x] `1.6` Write `tests/conftest.py` and `tests/unit/test_synthetic_chaos.py` verifying batch determinism, skew ratios, CDC ops, late events, schema drift, and corrupt row injection.
- [x] `1.7` Write `documentation/handoffs/phase_1_handoff.md` and `documentation/explanation/phase-1.md`.
- [x] `1.8` **RUN / VERIFY:** Run `./.venv/Scripts/python scripts/generate_batches.py` and `./.venv/Scripts/pytest tests/unit/` — verify Spark+Delta session boots locally on Windows and all tests pass.

**Success Criteria:** Local PySpark + Delta Lake boots cleanly on Windows, Batches 1–3 generate deterministically with all injected DE edge cases, and unit tests pass 100%.

---

## Phase 2 — Bronze Layer, Schema Evolution, ANSI-Safe Parsing & Quarantine
**Assigned Model:** `Gemini 4 Hydrogen`  
**Goal:** Implement ELT append-only Bronze ingestion with audit columns, schema evolution (`mergeSchema`), ANSI-safe `try_cast` parsing, and Quarantine (Dead-Letter Queue) routing.

- [x] `2.1` Implement `src/voltstream/ingestion/bronze_loader.py` supporting JSON/CSV/Parquet raw landing reads with string-safe schemas, ingestion metadata (`_batch_id`, `_ingest_ts`, `_source_file`, `_raw_payload_json`), and `mergeSchema=true` Delta append.
- [x] `2.2` Implement `src/voltstream/ingestion/quarantine.py` applying ANSI-safe `try_cast` checks, required PK checks, and business bounds (`kwh_delivered > 0`, `total_amount >= 0`, valid `event_ts`), routing failed rows with explicit failure reason codes to `quarantine_records`.
- [x] `2.3` Write `tests/integration/test_bronze_and_quarantine.py` testing Batch 1 clean ingest, Batch 3 schema evolution (`promo_code`, `grid_carbon_g_per_kwh`), and ANSI-safe routing of malformed strings/negative amounts to `quarantine_records` without crashing under `spark.sql.ansi.enabled=true`.
- [x] `2.4` Write `documentation/handoffs/phase_2_handoff.md` and `documentation/explanation/phase-2.md`.
- [x] `2.5` **RUN / VERIFY:** Execute `./.venv/Scripts/pytest tests/unit tests/integration/test_bronze_and_quarantine.py` with `spark.sql.ansi.enabled=true` and confirm 100% pass.

**Success Criteria:** Schema drift appends cleanly, corrupt rows never crash ANSI Spark, and Quarantine captures exact error diagnostics.

---

## Phase 3 — Silver Layer: Deduplication, CDC/SCD Type 2, Watermarking & Late Data
**Assigned Model:** `Gemini 4 Hydrogen`  
**Goal:** Build stateful watermark & lookback processing, intra-batch deduplication, idempotent Delta `MERGE INTO` for sessions, and full multi-op (`I/U/D`) CDC + SCD Type 2 history for customers.

- [x] `3.1` Implement `src/voltstream/silver/watermark_manager.py` managing `meta_watermarks` (`get_watermark_with_lookback`, `commit_watermark`) with configurable lookback window (default 72h).
- [x] `3.2` Implement `src/voltstream/silver/stations_processor.py` conforming `silver_stations`.
- [x] `3.3` Implement `src/voltstream/silver/sessions_processor.py` with `ROW_NUMBER()` intra-batch deduplication, late-arrival lookback filtering, and idempotent Delta `MERGE INTO` into `silver_charging_sessions`.
- [x] `3.4` Implement `src/voltstream/silver/customers_cdc_scd2.py` handling intra-batch CDC collapse (`op_seq DESC`), `row_hash` change detection, 2-step SCD Type 2 Delta `MERGE INTO` (`effective_from`, `effective_to`, `is_current`, `is_deleted`), and `last_op_seq` idempotency guard.
- [x] `3.5` Write `tests/integration/test_silver_cdc_scd2.py` and `tests/integration/test_silver_watermark_late_data.py` proving SCD2 version chaining, soft deletes, late-arriving event integration, and 100% batch re-run idempotency.
- [x] `3.6` Write `documentation/handoffs/phase_3_handoff.md` and `documentation/explanation/phase-3.md`.
- [x] `3.7` **RUN / VERIFY:** Run `./.venv/Scripts/pytest tests/unit tests/integration/` and verify all Silver CDC/SCD2, watermark, late-data, and idempotency tests pass.

**Success Criteria:** CDC `I/U/D` transitions produce accurate SCD2 timelines, late arrivals update Silver cleanly, and double-running any batch yields zero duplicates.

---

## Phase 4 — Skew Mitigation Lab, Storage Optimization & Gold Marts + DQ Gate
**Assigned Model:** `Gemini 4 Hydrogen`  
**Goal:** Engineer and benchmark Serverless-safe skew fixes, remediate small-files fragmentation via `OPTIMIZE`/Liquid Clustering, build Gold KPI marts, and enforce cross-layer reconciliation gates.

- [x] `4.1` Implement `src/voltstream/optimization/skew_lab.py` (100% free of `.rdd` / `.cache()`):
  - Partition distribution profiler (`spark_partition_id()` min/median/p95/max/skew ratio).
  - Strategy 1: Baseline unoptimized skewed join & aggregation.
  - Strategy 2: Broadcast Hash Join (`F.broadcast`).
  - Strategy 3: Adaptive Query Execution (`spark.sql.adaptive.enabled` + `skewJoin.enabled`).
  - Strategy 4: Pure-DataFrame Key Salting (`F.floor(F.rand() * N)` + `F.explode(F.sequence())`) + Two-Stage Salted Aggregation + `NULL`-Key Isolation.
  - Writes structured benchmark records to `meta_skew_benchmarks`.
- [x] `4.2` Implement `src/voltstream/optimization/storage_maintenance.py` measuring pre/post file counts, running Delta `OPTIMIZE` (plus Liquid Clustering `CLUSTER BY` where supported / `ZORDER BY` fallback), and `VACUUM` retention safety.
- [x] `4.3` Implement `src/voltstream/gold/marts_builder.py` creating `gold_daily_revenue_kpis`, `gold_fleet_skew_analytics`, and `gold_station_utilization_sla` using skew-mitigated joins/aggregations and affected-date recomputation for late events.
- [x] `4.4` Implement `src/voltstream/quality/reconciliation.py` asserting data contracts and cross-layer row conservation (`Bronze == Silver Valid + Intra-Batch Deduped + Quarantine`) logged to `meta_dq_audit`.
- [x] `4.5` Write `tests/integration/test_skew_and_storage.py` and `tests/integration/test_gold_and_reconciliation.py` proving functional equivalence across all skew strategies, measurable partition skew reduction, file-count compaction, and reconciliation gate accuracy.
- [x] `4.6` Write `documentation/handoffs/phase_4_handoff.md` and `documentation/explanation/phase-4.md`.
- [x] `4.7` **RUN / VERIFY:** Run `./.venv/Scripts/pytest` across all unit + integration tests and capture real local skew & compaction metrics.

**Success Criteria:** Salted & Broadcast/AQE strategies produce mathematically identical Gold outputs while dramatically cutting max-to-median partition skew; `OPTIMIZE` reduces file count; reconciliation gate passes 100%.

---

## Phase 5 — Databricks Free Edition Deployment Pack, E2E Suite & Master Guide
**Assigned Model:** `Gemini 4 Hydrogen`  
**Goal:** Package thin Databricks Free Edition Serverless notebooks, SQL Warehouse queries, Lakeflow 5-task runbook, full E2E pipeline runner & tests, root `README.md`, `COMPREHENSIVE_WHY_HOW_GUIDE.md`, and final clean git commit.

- [x] `5.1` Create thin Databricks Free Edition Serverless notebooks (`notebooks/00_setup_unity_catalog.py` through `notebooks/04_gold_marts_and_dq_gate.py`) importing `src/voltstream` via Git Folders and reading/writing Unity Catalog Volumes & Managed Tables.
- [x] `5.2` Create `sql/gold_analytics_queries.sql` (Databricks SQL Warehouse 2X-Small dashboard queries) and `docs/databricks_free_edition_runbook.md` (step-by-step Git Folder connection, UC Volume upload from Google Drive/local, and Lakeflow 5-task Job setup).
- [x] `5.3` Create `scripts/run_local_pipeline.py` (orchestrating Batches 1 -> 2 -> 3 + Skew Lab + Storage Optimize + Gold Marts + Reconciliation Report locally) and `tests/e2e/test_full_medallion_pipeline.py` (full Batches 1–3 + idempotent re-run + static Serverless AST check verifying zero `.rdd`/`.cache()`/`.persist()` calls in `src/` & `notebooks/`).
- [x] `5.4` Write polished `README.md` (with Mermaid diagram, setup, local run, Databricks Free Edition guide, skew benchmarks, and interview scenario matrix) and `documentation/COMPREHENSIVE_WHY_HOW_GUIDE.md`.
- [x] `5.5` Write `documentation/handoffs/phase_5_handoff.md` and `documentation/explanation/phase-5.md`.
- [x] `5.6` **RUN / VERIFY:** Run full `scripts/run_local_pipeline.py` and full `./.venv/Scripts/pytest` (unit + integration + e2e) after final edits; verify `git status` is clean of `.env`/data/temp artifacts, and create the clean final `git commit` on `main`.

**Success Criteria:** Complete end-to-end local execution & test suite pass 100%, Databricks Free Edition notebooks pass static Serverless compliance check, all docs are complete, and final git commit is recorded cleanly.
