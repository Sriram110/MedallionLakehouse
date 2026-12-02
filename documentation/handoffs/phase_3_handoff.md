# Phase 3 Handoff — Silver Layer: Deduplication, CDC/SCD Type 2, Watermarking & Late Data

**Completed by:** `Gemini 4 Hydrogen`  
**Date:** 2026-12-02  
**Status:** ✅ Complete

---

## What Was Built
- **Watermark & Lookback Manager (`src/voltstream/silver/watermark_manager.py`):**
  - Persists incremental watermarks in `meta_watermarks` via Delta `MERGE` with monotonic advancement (`src.watermark_ts >= tgt.watermark_ts`), configurable `lookback_hours` (default `72h`), and `spark_ts_to_utc` conversion handling PySpark's naive OS-local `TimestampType` returns.
- **Silver Stations Dimension (`src/voltstream/silver/stations_processor.py`):**
  - Validates, deduplicates on `station_id`, and idempotently `MERGE`s `bronze_stations` into `silver_stations` (handles Batch 1 initial 20 stations and Batch 3 new stations + `STN-005` 350 kW upgrade).
- **Silver Charging Sessions (`src/voltstream/silver/sessions_processor.py`):**
  - Supports both targeted `batch_id` runs and pure incremental watermark + 72h lookback window scans (`batch_id=None`).
  - Applies deterministic `ROW_NUMBER()` intra-batch deduplication (`_ingest_ts DESC, event_ts DESC, kwh_delivered DESC, total_amount DESC`), idempotent Delta `MERGE INTO silver_charging_sessions` guarded by `src._updated_ts >= tgt._updated_ts`, captures `impacted_event_dates` (including late-arrival `2026-11-26`), and commits `meta_watermarks` after merge success.
- **Silver Customers CDC & SCD Type 2 (`src/voltstream/silver/customers_cdc_scd2.py`):**
  - Collapses multi-op CDC transitions per `customer_id` (`op_seq DESC, op_ts DESC, _ingest_ts DESC`).
  - Computes SHA-256 `row_hash` across tracked attributes (`customer_name`, `account_tier`, `fleet_flag`, `region`) and guards against re-runs/stale events via `op_seq > tgt_max_op_seq`.
  - Executes a single atomic Delta `MERGE INTO silver_customers_scd2` via a Serverless-safe staging Delta table (`_stg_customers_cdc_merge`) handling `I`, changed `U` (expire + insert), `D` (soft delete `is_current=false, is_deleted=true`), and no-op `U` (`NOOP_SEQ_BUMP` with zero duplicate history rows).
- **Runtime & Cross-Platform Fixes (`src/voltstream/spark_session.py`):**
  - Enforced `spark.sql.session.timeZone=UTC`, bypassed online Ivy resolution when `.tools/ivy2/jars/*.jar` are cached (`file:///` URIs), and updated SCD2 current-row sentinel to Windows-safe `'2999-12-31 23:59:59'` (avoids Windows CRT `OSError: [Errno 22]` on `9999-12-31` in `datetime.fromtimestamp`).
- **Integration Tests:** `tests/integration/test_silver_cdc_scd2.py` and `tests/integration/test_silver_watermark_late_data.py`.

---

## Key Files Created / Modified
| File | Purpose |
| :--- | :--- |
| `src/voltstream/spark_session.py` | Added `UTC` session timezone + cached `spark.jars` (`file:///`) fast path |
| `src/voltstream/silver/watermark_manager.py` | `meta_watermarks` state table, 72h lookback math, and `spark_ts_to_utc` |
| `src/voltstream/silver/stations_processor.py` | Conformed `silver_stations` upsert processor |
| `src/voltstream/silver/sessions_processor.py` | Dedup + late-arrival `MERGE` + watermark commit for `silver_charging_sessions` |
| `src/voltstream/silver/customers_cdc_scd2.py` | Multi-op CDC collapse, `row_hash`, and atomic SCD Type 2 Delta `MERGE` |
| `tests/integration/test_silver_cdc_scd2.py` | Verifies SCD2 version chaining, soft deletes, no-op skip, and re-run idempotency |
| `tests/integration/test_silver_watermark_late_data.py` | Verifies 72h lookback, 150-dupe removal, late-arrival updates, stale-batch safety |
| `documentation/system_architecture.md` | Updated SCD2 active `effective_to` sentinel note to `'2999-12-31 23:59:59'` |

---

## Architecture Decisions Made
1. **Single Atomic `MERGE` via Delta Staging (`_stg_customers_cdc_merge`):** Instead of `.cache()` or separate non-atomic expire/insert queries, staged `merge_key` (`customer_id` vs `NULL`) drives all `DELETE`, `EXPIRE`, `NOOP_SEQ_BUMP`, and `INSERT` actions in one Delta ACID commit.
2. **Windows-Safe SCD2 High-Water Sentinel (`2999-12-31 23:59:59`):** Python on Windows raises `OSError: [Errno 22]` inside `datetime.fromtimestamp()` for years > 3000 when `.collect()` deserializes Spark `TimestampType`; `'2999-12-31 23:59:59'` works identically across Windows, Linux, and Databricks.
3. **Explicit UTC Session Timezone (`spark.sql.session.timeZone=UTC`):** Eliminates host timezone drift (`IST +05:30`) between Spark `to_date` / timestamps and Databricks Serverless.

---

## How Things Connect
- Phase 2's `validate_and_quarantine_*` feeds typed valid records directly into `stations_processor`, `sessions_processor`, and `customers_cdc_scd2`.
- `# TODO Phase 4:` `src/voltstream/optimization/skew_lab.py` will benchmark `silver_charging_sessions` joined against `silver_customers_scd2` (`is_current = true`) and `silver_stations`.
- `# TODO Phase 4:` `src/voltstream/gold/marts_builder.py` will read `silver_charging_sessions`, `silver_customers_scd2`, and `silver_stations` (recomputing `impacted_event_dates` for late arrivals).
- `# TODO Phase 4:` `src/voltstream/quality/reconciliation.py` will audit `SessionsProcessResult` counts (`bronze_rows == valid_rows + deduped_rows + quarantined_rows`).

---

## Database / Schema / Artifact State
- Silver Delta tables verified via integration tests:
  - `silver_stations`: 22 rows after Batch 3 (`STN-005` upgraded to `350 kW`).
  - `silver_charging_sessions`: 8,270 unique valid rows after Batches 1–3 (`2000 + 4830 new in B2 + 1440 valid in B3`; 20 B1 records updated by B2 late arrivals; 150 dupes dropped; 60 corrupt quarantined).
  - `silver_customers_scd2`: 117 historical rows, 109 active customers after Batches 1–3 (`CUST-011/012` collapsed cleanly, `CUST-020/021` soft-deleted, `CUST-030` no-op skipped).
  - `meta_watermarks`: Tracks `silver_charging_sessions` watermark monotonically.

---

## Environment / Config
- No new dependencies or `.env` keys added in Phase 3.

---

## Known Issues / Incomplete Items
- None for Phase 3 scope; Skew Mitigation Lab, `OPTIMIZE`/Liquid Clustering, Gold Marts, and Reconciliation Gate are Phase 4.

---

## What the Next Phase Needs to Know
1. Read `documentation/project_plan.md`, `documentation/system_architecture.md`, `documentation/task_checklist.md`, and this handoff before starting Phase 4.
2. When joining `silver_charging_sessions` with `silver_customers_scd2` in `skew_lab.py` and `marts_builder.py`, remember:
   - `silver_charging_sessions` contains ~15% `customer_id IS NULL` guest sessions and ~65% hot fleet keys (`CUST-001`, `CUST-002`, `CUST-003`).
   - `silver_customers_scd2` has both active and historical/deleted rows; join active customer attributes via `is_current = true` (or point-in-time `event_ts BETWEEN effective_from AND effective_to` where applicable, defaulting `NULL`/unmatched guests cleanly to `GUEST_UNKNOWN` / `UNREGISTERED`).
3. Keep `skew_lab.py` 100% free of `.rdd` and `.cache()` (use `F.spark_partition_id()`, `F.floor(F.rand(42) * N)`, and `F.explode(F.sequence(...))`).

---

## How to Verify This Phase Works
```powershell
.venv\Scripts\python.exe -m ruff check src tests scripts
.venv\Scripts\python.exe -m pytest tests/unit tests/integration
```
Observed: `ruff` `All checks passed!`, and `pytest` passed `10 passed in 201.99s (0:03:21)`.
