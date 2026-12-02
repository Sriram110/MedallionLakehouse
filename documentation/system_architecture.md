# VoltStream Medallion Lakehouse — System Architecture

**Version:** 1.0  
**Target Runtimes:** Local Windows (`PySpark` + `delta-spark`) & Databricks Free Edition (`Serverless Spark Connect` + `Unity Catalog`)  
**Last Updated:** 2026-12-02

---

## 1. Repository Directory Structure

```text
voltstream-medallion-lakehouse/
├── documentation/
│   ├── project_plan.md
│   ├── system_architecture.md
│   ├── task_checklist.md
│   ├── COMPREHENSIVE_WHY_HOW_GUIDE.md       # Synthesized in Phase 5
│   ├── handoffs/                            # Mandatory phase-to-phase technical briefings
│   └── explanation/                         # Mandatory beginner-friendly phase deep-dives
├── src/
│   └── voltstream/
│       ├── __init__.py
│       ├── config.py                        # Dual-runtime settings (local paths vs UC catalog/volumes)
│       ├── spark_session.py                 # Serverless-safe SparkSession & Delta builder
│       ├── generator/
│       │   ├── __init__.py
│       │   └── synthetic_chaos.py           # Deterministic Batches 1-3 (skew, CDC, late data, drift, corrupt)
│       ├── ingestion/
│       │   ├── __init__.py
│       │   ├── bronze_loader.py             # ELT raw append-only loader + audit metadata
│       │   └── quarantine.py                # ANSI-safe try_cast validator & DLQ router
│       ├── silver/
│       │   ├── __init__.py
│       │   ├── watermark_manager.py         # Watermark state + lookback window management
│       │   ├── sessions_processor.py        # Dedup + late-arriving idempotent Delta MERGE
│       │   ├── customers_cdc_scd2.py        # Multi-op CDC (I/U/D) + SCD Type 2 Delta MERGE
│       │   └── stations_processor.py        # Conformed station dimension loader
│       ├── optimization/
│       │   ├── __init__.py
│       │   ├── skew_lab.py                  # Baseline vs BHJ vs AQE vs DF-Salting + NULL-split benchmarks
│       │   └── storage_maintenance.py       # Small-file metrics, OPTIMIZE, Liquid Clustering, VACUUM
│       ├── gold/
│       │   ├── __init__.py
│       │   └── marts_builder.py             # Star-schema & OBT Gold analytics marts
│       └── quality/
│           ├── __init__.py
│           └── reconciliation.py            # Bronze == Silver + Dedup + Quarantine gate & contracts
├── notebooks/                               # Thin Databricks Free Edition Serverless entrypoints
│   ├── 00_setup_unity_catalog.py
│   ├── 01_bronze_and_quarantine.py
│   ├── 02_silver_cdc_scd2_and_sessions.py
│   ├── 03_skew_lab_and_storage_optimize.py
│   └── 04_gold_marts_and_dq_gate.py
├── scripts/
│   ├── generate_batches.py                  # CLI to generate Batches 1-3 locally / Drive landing
│   ├── drive_sync.py                        # Google Drive Desktop / URL sync & UC Volume prep helper
│   └── run_local_pipeline.py                # End-to-end local Medallion pipeline runner
├── sql/
│   └── gold_analytics_queries.sql           # Ready-to-run queries for Databricks SQL Warehouse
├── tests/
│   ├── conftest.py                          # Shared local Spark + Delta temp-dir fixtures
│   ├── unit/
│   ├── integration/
│   └── e2e/
├── data/                                    # Gitignored generated data & local Delta lakehouse
├── docs/
│   └── databricks_free_edition_runbook.md   # Step-by-step UC Volume, Git Folder & Lakeflow setup
├── .env.example
├── .gitignore
├── pyproject.toml
├── requirements.txt
└── README.md
```

---

## 2. Dual-Runtime & Databricks Free Edition Constraints

Databricks Free Edition executes exclusively on **Serverless Compute (Spark Connect)**. All modules inside `src/voltstream/` MUST satisfy these runtime invariants:

| Constraint | Rule Enforced in Codebase |
| :--- | :--- |
| **No RDD APIs** | Never invoke `.rdd`, `mapPartitions`, or `SparkContext.parallelize`. Partition diagnostics use `F.spark_partition_id()`. Salting uses `F.floor(F.rand() * N)` + `F.explode(F.sequence(...))`. |
| **No Explicit Caching** | Never invoke `df.cache()`, `df.persist()`, or `CACHE TABLE`. Reused intermediate DataFrames are persisted as Delta tables or recomputed cleanly via Serverless caching. |
| **ANSI SQL Mode ON by Default** | Never rely on implicit casts throwing silent `NULL`s. Bronze reads raw/string-safe schemas; Silver validation applies `F.expr("try_cast(...)")` and routes invalid rows to `quarantine_records`. |
| **No Legacy DBFS Mounts / Outbound Net** | Raw files read from `config.raw_landing_path` (`./data/landing` locally or `/Volumes/<catalog>/<schema>/<volume>` on Databricks). Google Drive sync happens externally via `scripts/drive_sync.py`. |
| **Max 5 Concurrent Job Tasks** | Databricks Lakeflow Job orchestration splits cleanly into <= 5 sequential/parallel tasks (`01 -> 02 -> 03 -> 04` + optional setup). |

---

## 3. ETL vs. ELT Architectural Boundary

- **Raw Landing -> Bronze (ELT Pattern):**
  - Data is extracted from landing files (`JSON`, `CSV`, `Parquet`) and loaded rapidly **as-is** into append-only Bronze Delta tables with minimal schema assumptions (numeric/timestamp fields captured as raw strings where needed so ANSI mode never aborts ingestion), enriched only with `_ingest_ts`, `_batch_id`, `_source_file`, and `_record_hash`.
- **Bronze -> Quarantine & Silver (ETL Pattern):**
  - Structured validation (`try_cast`, required field checks, domain bounds) extracts invalid rows into `quarantine_records` while valid rows undergo deduplication, watermark filtering, SCD Type 2 merging, and normalization into conformed Silver Delta tables.
- **Silver -> Gold (Skew-Aware Analytical ETL):**
  - Star-schema joins and multi-dimensional aggregations use Broadcast Hash Joins, AQE skew optimization, or DataFrame Salting + `NULL` isolation to build Gold KPI marts protected by a reconciliation quality gate.

---

## 4. Table Schemas & Medallion Data Model

### 4.1 Raw Landing Sources (3 Feeds)

1. **`charging_sessions`** (JSON / Parquet — Fact Event Feed)
   - `session_id` (string, PK), `customer_id` (string, FK — skewed + `NULL` guest sessions), `station_id` (string, FK), `charger_type` (string: `DC_FAST` | `LEVEL_2`), `kwh_delivered` (double/string in raw), `unit_price` (double/string in raw), `total_amount` (double/string in raw), `currency` (string), `event_ts` (timestamp/string), `batch_date` (date/string)
   - *Batch 3 Schema Drift Columns:* `promo_code` (nullable string), `grid_carbon_g_per_kwh` (nullable double)

2. **`customers_cdc`** (JSON / Parquet — Change Data Capture Feed)
   - `customer_id` (string, BK), `customer_name` (string), `account_tier` (string: `STANDARD` | `PRO` | `ENTERPRISE_FLEET`), `fleet_flag` (boolean), `region` (string), `op_type` (string: `I` | `U` | `D`), `op_seq` (long), `op_ts` (timestamp)

3. **`stations_dim`** (CSV / Parquet — Dimension Feed)
   - `station_id` (string, PK), `station_name` (string), `city` (string), `state` (string), `power_kw` (int), `operator_zone` (string)

### 4.2 Bronze Layer Tables
- `bronze_charging_sessions`: All raw string-safe columns + `_batch_id`, `_ingest_ts`, `_source_file`, `_raw_payload_json`
- `bronze_customers_cdc`: Raw CDC fields + `_batch_id`, `_ingest_ts`, `_source_file`
- `bronze_stations`: Raw station fields + `_batch_id`, `_ingest_ts`, `_source_file`

### 4.3 Quarantine Table (`quarantine_records`)
- `quarantine_id` (string UUID/hash)
- `source_table` (string)
- `batch_id` (string)
- `natural_key` (string, nullable)
- `raw_payload_json` (string)
- `failure_reason` (string — e.g., `ANSI_CAST_ERROR:kwh_delivered`, `NEGATIVE_AMOUNT`, `MISSING_PK`)
- `quarantined_ts` (timestamp)

### 4.4 Silver Layer Tables
- `silver_charging_sessions`:
  - Typed columns (`session_id`, `customer_id`, `station_id`, `charger_type`, `kwh_delivered` DECIMAL(12,3), `unit_price` DECIMAL(10,4), `total_amount` DECIMAL(12,2), `currency`, `event_ts` TIMESTAMP, `event_date` DATE, `promo_code`, `grid_carbon_g_per_kwh`, `_batch_id`, `_updated_ts`)
  - Upserted idempotently on `session_id`; clustered by `(event_date, station_id)`
- `silver_customers_scd2`:
  - `customer_sk` (string surrogate SHA-256 of `customer_id || op_seq`), `customer_id`, `customer_name`, `account_tier`, `fleet_flag`, `region`, `row_hash` (SHA-256 of tracked business attributes), `effective_from` (timestamp), `effective_to` (timestamp; `'2999-12-31 23:59:59'` for current, Windows-safe `datetime.fromtimestamp` sentinel), `is_current` (boolean), `is_deleted` (boolean), `last_op_seq` (long)
- `silver_stations`:
  - Typed `station_id`, `station_name`, `city`, `state`, `power_kw`, `operator_zone`, `_updated_ts`

### 4.5 Metadata & Control Tables
- `meta_watermarks`: `pipeline_name`, `watermark_ts`, `lookback_hours`, `last_batch_id`, `updated_at`
- `meta_dq_audit`: `run_id`, `batch_id`, `table_name`, `bronze_rows`, `silver_valid_rows`, `deduped_rows`, `quarantined_rows`, `reconciliation_passed`, `checked_at`
- `meta_skew_benchmarks`: `run_id`, `scenario`, `strategy`, `input_rows`, `num_partitions`, `max_partition_rows`, `median_partition_rows`, `skew_ratio`, `duration_ms`, `created_at`

### 4.6 Gold Layer Marts
- `gold_daily_revenue_kpis`: `(event_date, operator_zone, account_tier, charger_type)` -> `total_sessions`, `total_kwh`, `gross_revenue`, `avg_ticket_size`, `late_arrival_sessions`
- `gold_fleet_skew_analytics`: `(customer_id, customer_name, account_tier, fleet_flag)` -> `lifetime_sessions`, `lifetime_kwh`, `lifetime_spend`, `last_session_ts` (built via skew-mitigated join/agg)
- `gold_station_utilization_sla`: `(station_id, station_name, city, event_date)` -> `session_count`, `total_kwh`, `estimated_carbon_g`, `max_ingest_lag_hours`

---

## 5. Core Engineering Mechanisms (State Machines & Algorithms)

### 5.1 Incremental Watermark & Late-Arriving Data State Machine

```text
[Read meta_watermarks(pipeline='silver_sessions')]
        │
        ▼ (If missing -> epoch 1970-01-01; else T_wm - lookback_hours [default 72h])
[Filter Bronze rows where _ingest_ts >= T_wm_safe OR event_ts >= T_wm - 72h]
        │
        ▼
[Validate & Route Bad Rows -> quarantine_records]
        │
        ▼
[Intra-batch Dedup: ROW_NUMBER() OVER (PARTITION BY session_id ORDER BY _ingest_ts DESC, event_ts DESC) == 1]
        │
        ▼
[Delta MERGE INTO silver_charging_sessions ON tgt.session_id = src.session_id]
   • WHEN MATCHED AND src._ingest_ts >= tgt._updated_ts -> UPDATE
   • WHEN NOT MATCHED -> INSERT
        │
        ▼
[Identify impacted event_dates -> Recompute only affected partitions in Gold]
        │
        ▼
[Commit new max(_ingest_ts) to meta_watermarks ONLY AFTER Silver MERGE + DQ Gate pass]
```

### 5.2 CDC & SCD Type 2 Merge Protocol

1. **Intra-Batch CDC Collapse:** For each `customer_id`, order events by `(op_seq DESC, op_ts DESC)` and take `rn = 1` (resolving duplicate/multiple transitions inside the same micro-batch).
2. **Attribute Hash (`row_hash`):** `sha2(concat_ws('||', coalesce(customer_name,''), coalesce(account_tier,''), coalesce(cast(fleet_flag as string),''), coalesce(region,'')), 256)`.
3. **2-Step Atomic SCD2 Delta Pattern (Spark SQL / DeltaTable `MERGE`):**
   - **Step A (Expire Changed or Deleted Current Rows):** Match active rows (`tgt.is_current = true`) where `src.op_type = 'D'` OR `src.row_hash <> tgt.row_hash` -> set `is_current = false`, `effective_to = src.op_ts`, and if `op_type = 'D'` set `is_deleted = true` (or insert final soft-delete tombstone row with `is_current = true, is_deleted = true`).
   - **Step B (Insert New Active Version):** Insert new rows for `I` and changed `U` (and optional tombstone for `D`) with `effective_from = src.op_ts`, `effective_to = '2999-12-31 23:59:59'`, `is_current = true`.
   - **Idempotency Guard:** Only process CDC events where `src.op_seq > coalesce(tgt.last_op_seq, -1)` so re-running the same batch produces zero duplicate history rows.

### 5.3 Serverless-Safe Data Skew Mitigation Pipeline

1. **Skew Profile Measurement (Zero `.rdd`):**
   ```python
   part_stats = df.groupBy(F.spark_partition_id().alias("pid")).count()
   # Compute min, median (percentile_approx(..., 0.5)), p95, max, skew_ratio = max / max(median, 1)
   ```
2. **NULL-Key Isolation Pattern:**
   - Before joining/aggregating on `customer_id` (where guest sessions have `customer_id IS NULL`), split `df_non_null = df.filter(F.col("customer_id").isNotNull())` and `df_null = df.filter(F.col("customer_id").isNull())`.
   - Process `df_null` via an aggregate or synthetic `'GUEST_UNKNOWN'` bucket with salting, avoiding single-task `NULL` bottlenecks.
3. **Pure-DataFrame Key Salting (For Skewed Fact-to-Large-Dim Join or Heavy Skewed Aggregation):**
   - **Fact side:** `df_salted = df.withColumn("salt", F.floor(F.rand(seed=42) * salt_factor).cast("int"))`
   - **Dim side (exploded `salt_factor` times):** `dim_salted = dim.withColumn("salt", F.explode(F.sequence(F.lit(0), F.lit(salt_factor - 1))))`
   - **Join:** Join on `["customer_id", "salt"]`, then drop `"salt"`.
   - **Two-Stage Salted Aggregation:** `agg_stage1 = df_salted.groupBy("customer_id", "salt").agg(...)` -> `agg_final = agg_stage1.groupBy("customer_id").agg(...)`.

### 5.4 Small Files Compaction & Liquid Clustering

- Batch 3 intentionally simulates **small-files fragmentation** (writing Bronze/Silver with excessive micro-partitions e.g. `repartition(64)` on small batches).
- `storage_maintenance.py` records pre-optimization file count via `DESCRIBE DETAIL` / `input_file_name()` count, applies:
  - **Databricks Runtime / Delta 3.x+:** `ALTER TABLE ... CLUSTER BY (event_date, station_id)` + `OPTIMIZE <table>`
  - **Local Spark compatibility fallback:** `OPTIMIZE <table>` (with `ZORDER BY` when Liquid Clustering is unavailable on older local Delta configurations, detected dynamically!) + `VACUUM` with configurable safety retention.
- Post-optimization metrics log file-count reduction and average file size improvement.

### 5.5 Cross-Layer Reconciliation Gate

Before Gold tables are refreshed for a `batch_id`:
$$\text{Bronze Rows}(\text{batch\_id}) == \text{Silver Upserted/Valid Rows}(\text{batch\_id}) + \text{Intra-Batch Deduped Rows}(\text{batch\_id}) + \text{Quarantined Rows}(\text{batch\_id})$$
If mismatch != `0` or critical null/negative assertions fail, the gate logs `FAIL` in `meta_dq_audit` and halts promotion to Gold.
