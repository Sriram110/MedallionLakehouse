# Phase 2 Handoff — Bronze Layer, Schema Evolution, ANSI-Safe Parsing & Quarantine

**Completed by:** `Gemini 4 Hydrogen`  
**Date:** 2026-12-02  
**Status:** ✅ Complete

---

## What Was Built
- **Shared Dual-Runtime Delta I/O Helper (`src/voltstream/delta_io.py`):**
  - Abstracts `table_exists`, `read_delta`, `get_delta_table`, and `write_delta` cleanly across Local filesystem Delta paths and Databricks Unity Catalog managed tables (with optional `mergeSchema`, `overwriteSchema`, `replaceWhere`, and `clusterBy` support).
- **Bronze ELT Ingestion Engine (`src/voltstream/ingestion/bronze_loader.py`):**
  - String-safe raw ingestion (`primitivesAsString=true` + `PERMISSIVE` for JSON, `inferSchema=false` for CSV, `NullType -> StringType` normalization so all-null drifted columns never crash Delta).
  - Attaches standard ELT audit metadata: `_batch_id`, `_ingest_ts`, `_source_file` (via `_metadata.file_path`, Serverless-compatible), and `_raw_payload_json` (via `to_json(struct(*))`).
  - Appends with `mergeSchema=true` so Batch 3's drifted columns (`promo_code`, `grid_carbon_g_per_kwh`) evolve Bronze cleanly, and gracefully skips datasets absent in a batch (e.g., `stations_dim` in Batch 2).
- **ANSI-Safe Quarantine DLQ Router (`src/voltstream/ingestion/quarantine.py`):**
  - Validates `charging_sessions`, `customers_cdc`, and `stations_dim` using `F.expr("try_cast(...)")` under `spark.sql.ansi.enabled=true` without ever crashing on malformed inputs (`"NaN_CORRUPT"`, `"$INVALID_AMT"`, `"2026-99-99T99:00:00Z"`).
  - Enforces PK presence, domain bounds (`kwh_delivered > 0`, `unit_price >= 0`, `total_amount >= 0`, valid `charger_type` / `op_type` / `power_kw`), collects all failure codes into `failure_reason`, and upserts failed rows idempotently into `quarantine_records` via Delta `MERGE` on deterministic `quarantine_id` (`SHA-256`).
- **Integration Tests (`tests/integration/test_bronze_and_quarantine.py`):**
  - End-to-end verification of Batches 1–3 ELT, schema evolution, 1,440 valid vs. 60 quarantined records in Batch 3, all 7 failure reason classes, and Quarantine re-run idempotency.

---

## Key Files Created / Modified
| File | Purpose |
| :--- | :--- |
| `src/voltstream/delta_io.py` | Unified Local/Databricks Delta table read/write/handle helper |
| `src/voltstream/ingestion/bronze_loader.py` | String-safe ELT Bronze loader + audit columns + `mergeSchema` |
| `src/voltstream/ingestion/quarantine.py` | ANSI-safe `try_cast` validators + idempotent `quarantine_records` DLQ |
| `tests/integration/test_bronze_and_quarantine.py` | Integration test verifying Batches 1–3 ELT, schema drift, and ANSI Quarantine |

---

## Architecture Decisions Made
1. **Shared `delta_io.py` Abstraction:** Extracted Local vs. Unity Catalog branching into `delta_io.py` instead of duplicating path/table checks across Bronze, Quarantine, Silver, and Gold modules.
2. **Idempotent Quarantine `MERGE`:** Rather than plain append to `quarantine_records`, each quarantined row receives a deterministic SHA-256 `quarantine_id` and merges into `quarantine_records` so re-running validation on a batch never creates duplicate DLQ rows.
3. **Zero `.cache()` Validation Counts:** `_evaluate_validation` computes `total_rows`, `valid_rows`, and `quarantined_rows` cleanly without `.cache()`, keeping 100% compatibility with Databricks Serverless Spark Connect.

---

## How Things Connect
- `bronze_loader.ingest_batch_to_bronze(...)` populates `bronze_charging_sessions`, `bronze_customers_cdc`, and `bronze_stations`.
- `quarantine.validate_and_quarantine_*` consumes Bronze DataFrames and returns `ValidationOutcome(valid_df, source_table, total_input_rows, valid_rows, quarantined_rows)` while routing invalid records to `quarantine_records`.
- `# TODO Phase 3:` `src/voltstream/silver/` processors (`stations_processor.py`, `sessions_processor.py`, `customers_cdc_scd2.py`, `watermark_manager.py`) will consume Bronze + Quarantine `valid_df` outputs using incremental watermarks and idempotent Delta `MERGE INTO`.
- `# TODO Phase 4:` `src/voltstream/quality/reconciliation.py` will compare `ValidationOutcome` / Bronze counts against Silver upserted + deduped + Quarantine counts.

---

## Database / Schema / Artifact State
- Verified schema behaviors in Delta Lake (via `pytest` temp Lakehouse):
  - `bronze_charging_sessions`: evolves from 14 columns (Batch 1/2) to 16 columns (Batch 3 adds `promo_code`, `grid_carbon_g_per_kwh`).
  - `quarantine_records`: 7-column DLQ schema (`quarantine_id`, `source_table`, `batch_id`, `natural_key`, `raw_payload_json`, `failure_reason`, `quarantined_ts`).

---

## Environment / Config
- No new `.env` variables or pip dependencies added in Phase 2.

---

## Known Issues / Incomplete Items
- None for Phase 2 scope; Silver deduplication, Watermarking, and CDC/SCD Type 2 merges are deferred to Phase 3.

---

## What the Next Phase Needs to Know
1. Read `documentation/project_plan.md`, `documentation/system_architecture.md`, `documentation/task_checklist.md`, and this handoff before starting Phase 3.
2. Notice `ValidationOutcome.valid_df` from `validate_and_quarantine_sessions` already outputs typed columns (`DECIMAL(12,3)`, `DECIMAL(10,4)`, `DECIMAL(12,2)`, `TIMESTAMP`, `event_date DATE`, `DOUBLE`), along with `_batch_id` and `_ingest_ts`.
3. In `watermark_manager.py`, remember: Batch 1–3 synthetic `_ingest_ts` values may be injected explicitly in tests (`ingest_ts` parameter on `ingest_batch_to_bronze`) so watermark + 72h lookback tests remain deterministic and fast.
4. For `customers_cdc_scd2.py`, collapse intra-batch multi-ops per `customer_id` (`op_seq DESC, op_ts DESC`) and compute `row_hash` BEFORE executing the 2-step SCD Type 2 `MERGE INTO` + `last_op_seq` idempotency guard (`src.op_seq > coalesce(tgt.last_op_seq, -1)`).

---

## How to Verify This Phase Works
```powershell
.venv\Scripts\python.exe -m ruff check src tests scripts
.venv\Scripts\python.exe -m pytest tests/unit tests/integration/test_bronze_and_quarantine.py
```
Observed: `ruff` `All checks passed!`, and `pytest` reported `8 passed in 94.75s (0:01:34)` with `spark.sql.ansi.enabled=true`.
