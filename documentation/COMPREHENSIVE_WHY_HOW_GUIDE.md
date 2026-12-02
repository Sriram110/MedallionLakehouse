# VoltStream Medallion Lakehouse — Comprehensive Engineering "Why & How" Guide

**Master Technical Reference Across Phases 0–5**

---

## 1. Why This Architecture Exists

Data Engineering interviews and production systems rarely fail on happy-path `SELECT * FROM csv -> WRITE parquet`. They break when:
1. **Upstream feeds inject bad types** into strict **ANSI SQL** runtimes (`"NaN_CORRUPT"` crashing the whole batch).
2. **80% of events belong to 3 fleet keys or `NULL`**, stalling 1 Spark executor task for hours while 99% of the cluster sits idle.
3. **CDC streams send multiple out-of-order `I`/`U`/`D` changes** and no-op updates for the same customer inside one micro-batch.
4. **Offline EV chargers sync 3 days late**, updating historical dates and silently skewing Gold daily KPIs if partition overwrites miss shifted dates.
5. **Frequent small batches fragment tables into dozens of tiny files**, degrading scan latency.
6. **Databricks Free Edition Serverless Compute** blocks `.rdd`, `.cache()`, legacy DBFS cloud mounts, and arbitrary outbound Google Drive API calls.

**VoltStream** solves all six systematically inside one unified, dual-runtime codebase (`src/voltstream/`).

---

## 2. Dual-Runtime Design (`Local` ↔ `Databricks Free Edition Serverless`)

| Concern | Local Windows Runtime | Databricks Free Edition Serverless | How `voltstream` Bridges Both |
| :--- | :--- | :--- | :--- |
| **Table Storage** | `./data/lakehouse/<layer>/<table>` | Managed UC tables (`workspace.voltstream.<table>`) | `VoltStreamConfig` + `delta_io.py` switches seamlessly via `RUNTIME_MODE`. |
| **Raw Landing** | `./data/landing/batch_00X/` | `/Volumes/workspace/default/raw_landing/batch_00X/` | `drive_sync.py` optionally mirrors Google Drive <-> local; upload UI/CLI stages to UC Volume. |
| **Execution API** | Local JVM Spark 3.5.10 + Delta 3.3.3 | Spark Connect (no `.rdd`, no `.cache()`) | Enforced by AST static compliance test (`test_databricks_serverless_ast_compliance`). |
| **Type Safety** | `spark.sql.ansi.enabled=true` | ANSI ON by default | String-safe Bronze ELT + `try_cast` Quarantine routing. |
| **Timezone** | `spark.sql.session.timeZone=UTC` | `UTC` | Prevents local OS timezone (`IST +05:30`) drift on dates & watermarks. |

---

## 3. Layer-by-Layer Engineering Mechanics

### 3.1 Raw -> Bronze (ELT) & Quarantine (DLQ)
- **Why ELT first?** Reading Batch 3 JSON with numeric inference fails or discards malformed strings before inspection. `bronze_loader.py` reads JSON with `primitivesAsString=true` (and normalizes all-null `NullType` fields to `StringType`) so every raw row lands safely with `_batch_id`, `_ingest_ts`, `_source_file` (`_metadata.file_path`), and `_raw_payload_json`, using `mergeSchema=true` to absorb drifted columns (`promo_code`, `grid_carbon_g_per_kwh`).
- **Why idempotent Quarantine `MERGE`?** `quarantine.py` evaluates `F.expr("try_cast(...)")` and domain checks (`kwh_delivered > 0`, `total_amount >= 0`, PK non-null), builds a `failure_reason` array using Catalyst higher-order `F.filter`, and merges invalid records by deterministic SHA-256 `quarantine_id` into `quarantine_records`. Re-running Batch 3 produces exact `60` DLQ rows—never `120`.

### 3.2 Silver Layer: Deduplication, Watermarking & SCD Type 2
- **Intra-Batch Deduplication (`sessions_processor.py`):** Delta `MERGE` throws an error if multiple incoming rows match the same `tgt.session_id`. `Window.partitionBy("session_id").orderBy(_ingest_ts DESC, event_ts DESC, kwh_delivered DESC, total_amount DESC)` deterministically selects 1 winner (dropping Batch 2's 150 duplicates).
- **Watermark + 72-Hour Lookback (`watermark_manager.py`):** `get_watermark_with_lookback` subtracts `72h` from the persisted `meta_watermarks` timestamp. Combined with `MERGE`'s `src._updated_ts >= tgt._updated_ts` condition, Batch 2's 200 late arrivals (`2026-11-26`) update/insert cleanly while stale Batch 1 re-runs never overwrite newer data.
- **Prior-Date Shift Protection:** When late Batch 2 corrections shifted 11 `SESS-B1-*` sessions from `2026-11-25`/`27` to `2026-11-26`, naive recomputation of only incoming dates left 11 stale rows in Gold (`6,841` vs `6,830`). Joining incoming `session_id`s against existing Silver *before* `MERGE` captures both prior and new `event_date`s for selective Gold `replaceWhere`.
- **Single-MERGE SCD Type 2 (`customers_cdc_scd2.py`):**
  1. Collapses multi-op intra-batch events per `customer_id` (`op_seq DESC`), reducing `CUST-011` and `CUST-012` cleanly to their final `ENTERPRISE_FLEET` state.
  2. Guards idempotency with `src.op_seq > coalesce(tgt.max_op_seq, -1)`.
  3. Computes SHA-256 `row_hash` to skip no-op updates (`CUST-030`) without polluting history.
  4. Stages `merge_key = customer_id` (to expire/delete/bump existing current rows) unioned with `merge_key = NULL` (to insert new active rows) into `_stg_customers_cdc_merge` (Serverless-safe replacement for `.cache()`), executing all SCD2 updates and inserts in **one atomic Delta transaction** with Windows-safe sentinel `2999-12-31 23:59:59`.

### 3.3 Skew Mitigation, Storage Compaction & Reconciliation
- **Serverless-Safe Key Salting + `NULL` Isolation (`skew_lab.py`):**
  - Splits `customer_id IS NULL` guest sessions out of the dimension join completely and aggregates them into `GUEST_UNKNOWN`.
  - Salts non-null `customer_id` rows with `floor(rand(42) * 8)` and explodes `customers_df` across `sequence(0, 7)`, reducing partition skew ratio from **6.394 -> 1.387** (`2,564 -> 1,452` max rows per partition) while producing **bit-identical** outputs across all 4 strategies (`112` customer rows).
- **Small Files Compaction (`storage_maintenance.py`):** Fragmenting `silver_charging_sessions` into 32 files and running `LIQUID_CLUSTER_OPTIMIZE(event_date, station_id)` + `VACUUM` compacted `32 -> 1` file (**96.88% reduction**) and `410,007 -> 203,253` bytes.
- **Cross-Layer Reconciliation Gate (`reconciliation.py`):** Enforces row conservation:
  $$\text{Bronze}(\text{batch}) = \text{Silver Valid}(\text{batch}) + \text{Deduped}(\text{batch}) + \text{Quarantined}(\text{batch})$$
  plus exact Gold row-count and `total_kwh` conservation across all 3 Gold marts before recording `PASS` in `meta_dq_audit`.

---

## 4. End-to-End Verification Playbook
1. Generate data: `.venv\Scripts\python.exe scripts\generate_batches.py`
2. Run pipeline: `.venv\Scripts\python.exe scripts\run_local_pipeline.py`
3. Verify all unit, integration, E2E, and Serverless AST compliance tests: `.venv\Scripts\python.exe -m pytest`
4. Lint check: `.venv\Scripts\python.exe -m ruff check src tests scripts notebooks`
