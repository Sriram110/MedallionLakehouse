# VoltStream Medallion Lakehouse

**Dual-Runtime Enterprise Data Engineering Lakehouse** (`Local PySpark 3.5 + Delta Lake 3.3` & `Databricks Free Edition Serverless / Unity Catalog`) engineered around real production failure modes tested in Data Engineering interviews: **80/20 + `NULL` hot-key data skew**, **multi-op CDC & SCD Type 2**, **72-hour late-arriving data & watermarking**, **schema evolution**, **ANSI SQL cast traps + Quarantine DLQ**, **small-files compaction (`OPTIMIZE` + Liquid Clustering)**, and **cross-layer DQ reconciliation**.

---

## Architecture Overview

```mermaid
flowchart LR
    subgraph GEN["Synthetic Chaos Generator (Python)"]
        B1["Batch 1: Baseline\n(2,000 sessions, 100 CDC, 20 stations)"]
        B2["Batch 2: Skew + CDC + Late\n(5,000 sessions, 150 dupes, 200 late, I/U/D)"]
        B3["Batch 3: Drift + Corrupt + Small Files\n(1,500 sessions, 32 parts, 60 bad rows)"]
    end

    subgraph RAW["Raw Landing & Staging"]
        LOC["Local data/landing/\n(Optional Google Drive Sync)"]
        VOL["Databricks UC Volume\n/Volumes/workspace/default/raw_landing"]
    end

    subgraph LAKE["Delta Lake Medallion Architecture"]
        BRZ["Bronze Layer (ELT)\nString-Safe + Audit + mergeSchema"]
        QUA["Quarantine / DLQ\nANSI try_cast + Domain Rules"]
        SLV["Silver Layer (ETL)\nDedup + 72h Watermark + SCD2 MERGE"]
        OPT["Skew Lab & Storage Maintain\nDF Salting + NULL Split + OPTIMIZE"]
        GLD["Gold Marts\nDaily Revenue, Fleet Skew, Station SLA"]
        META["Control & Audit\nmeta_watermarks, meta_dq_audit, meta_skew_benchmarks"]
    end

    GEN --> LOC -->|"Upload for Cloud"| VOL
    LOC & VOL --> BRZ
    BRZ --> QUA
    BRZ --> SLV
    SLV --> OPT --> GLD
    BRZ & SLV & GLD --> META
```

---

## Interview Scenario Matrix

| DE Interview Topic | Where Implemented | Verified Behavior |
| :--- | :--- | :--- |
| **ELT vs. ETL Boundary** | `src/voltstream/ingestion/bronze_loader.py` | Raw JSON/CSV read string-safely (`primitivesAsString=true`) with `_batch_id`, `_ingest_ts`, `_source_file`, `_raw_payload_json` before typed ETL. |
| **ANSI SQL Mode & Quarantine DLQ** | `src/voltstream/ingestion/quarantine.py` | Runs under `spark.sql.ansi.enabled=true`; `try_cast` + domain checks route 60 corrupt Batch 3 rows into `quarantine_records` idempotently via `MERGE`. |
| **Schema Drift** | `bronze_loader.py` + `quarantine.py` | `mergeSchema=true` evolves Bronze seamlessly when Batch 3 introduces `promo_code` and `grid_carbon_g_per_kwh`. |
| **Deduplication & Idempotency** | `sessions_processor.py` + `customers_cdc_scd2.py` | `ROW_NUMBER()` collapses 150 intra-batch dupes; `MERGE` + `last_op_seq` ensures re-running Batches 1–3 yields zero duplicates. |
| **Watermarking & Late Data** | `watermark_manager.py` + `marts_builder.py` | 72h lookback + `MERGE` captures 200 Batch 2 late arrivals (`2026-11-26`); tracks prior + new `event_date`s for selective Gold `replaceWhere`. |
| **Multi-Op CDC & SCD Type 2** | `customers_cdc_scd2.py` | Collapses multi-op `I/U/D` streams, skips no-op updates via SHA-256 `row_hash`, soft-deletes (`is_deleted=true`), and chains SCD2 history in one atomic `MERGE`. |
| **Serverless-Safe Skew Mitigation** | `src/voltstream/optimization/skew_lab.py` | Zero `.rdd` / `.cache()`. Compares Baseline vs. Broadcast vs. AQE vs. Pure-DF Key Salting (`floor(rand()*8)` + `explode(sequence())`) + `NULL` isolation. |
| **Small Files & Liquid Clustering** | `storage_maintenance.py` | Compacts 32 small files via `OPTIMIZE` + `CLUSTER BY (event_date, station_id)` + `VACUUM`, cutting file count by **96.88%**. |
| **Cross-Layer DQ Reconciliation** | `src/voltstream/quality/reconciliation.py` | Enforces `Bronze == Silver Valid + Deduped + Quarantine` & Gold count/kWh conservation before approving promotion. |

---

## Observed Local Benchmarks (`scripts/run_local_pipeline.py`)

### 1. Cross-Layer Row Reconciliation (Batches 1–3)
| Batch | Bronze Raw | Silver Valid | Intra-Batch Deduped | Quarantined | Cumulative Silver Sessions | Gate Status |
| :--- | ---: | ---: | ---: | ---: | ---: | :--- |
| `batch_001` | 2,000 | 2,000 | 0 | 0 | 2,000 | PASSED |
| `batch_002` | 5,000 | 4,850 | 150 | 0 | 6,830 *(20 late updates + 4,830 new)* | PASSED |
| `batch_003` | 1,500 | 1,440 | 0 | 60 | 8,270 | PASSED |

### 2. Data Skew Mitigation Benchmark (`8,270` Sessions × `111+1` Customers, 8 Partitions)
| Strategy | Max Partition Rows | Median Partition Rows | Skew Ratio (`max/median`) | Duration | Output Rows |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `baseline_unsalted` | 2,564 | 401.0 | **6.394** | 1,937 ms | 112 |
| `broadcast_hash_join` | 2,564 | 401.0 | 6.394 | 1,838 ms | 112 |
| `aqe_skew_join` | 2,564 | 401.0 | 6.394 | 1,684 ms | 112 |
| `pure_df_salting_x8_null_isolated` | **1,452** | **1,047.0** | **1.387** *(78.3% drop)* | 3,166 ms | 112 |

> *Takeaway:* Pure-DF Salting + `NULL` isolation reduces partition skew ratio from **6.394 -> 1.387**. On small 8k-row local tests, 2-stage aggregation adds minor coordination latency vs. AQE/BHJ, whereas on multi-million-row cluster joins it prevents single-task OOM and disk-spill stragglers.

### 3. Delta Storage Compaction (`silver_charging_sessions`)
- **Strategy Applied:** `LIQUID_CLUSTER_OPTIMIZE(event_date, station_id)` + `VACUUM`
- **File Count:** `32` small files -> **`1`** file (**96.88% reduction**)
- **Footprint:** `410,007` bytes -> `203,253` bytes (**50.43% smaller**)

---

## Local Setup & Execution (Windows)

### Prerequisites
- **Python 3.12** + **`uv`**
- **JDK 17** & **Hadoop `winutils.exe`/`hadoop.dll`** (auto-detected from `JAVA_HOME`/`HADOOP_HOME` or `.tools/` via `src/voltstream/spark_session.py`)

### Run Locally
```powershell
# 1. Create virtual environment & install dependencies
uv venv .venv --python 3.12
uv pip install --python .venv\Scripts\python.exe -r requirements.txt
uv pip install --python .venv\Scripts\python.exe --no-deps -e .

# 2. Generate Batches 1-3 synthetic chaos datasets into data/landing/
.venv\Scripts\python.exe scripts\generate_batches.py

# 3. Run full end-to-end Medallion pipeline locally (prints & saves JSON reports to data/reports/)
.venv\Scripts\python.exe scripts\run_local_pipeline.py

# 4. Run full automated test suite (Unit + Integration + E2E + Serverless AST Compliance)
.venv\Scripts\python.exe -m pytest

# 5. Lint codebase
.venv\Scripts\python.exe -m ruff check src tests scripts notebooks
```

### Optional Google Drive Sync
```powershell
# Mirror generated raw batches to/from a Google Drive Desktop folder
.venv\Scripts\python.exe scripts\drive_sync.py --direction push --drive-dir "G:\My Drive\voltstream_raw"

# Print Databricks Unity Catalog Volume staging steps
.venv\Scripts\python.exe scripts\drive_sync.py --direction uc-guide
```

---

## Databricks Free Edition Execution
All core logic in `src/voltstream/` passes strict static AST checks confirming zero `.rdd`, `.cache()`, `.persist()`, or `parallelize` calls. Follow [databricks_free_edition_runbook.md](docs/databricks_free_edition_runbook.md) to:
1. Connect this repository via **Databricks Git Folders**.
2. Run `notebooks/00_setup_unity_catalog.py` to provision `workspace.voltstream` and `/Volumes/workspace/default/raw_landing`.
3. Upload `batch_001`, `batch_002`, and `batch_003` into the UC Volume.
4. Execute `notebooks/01` -> `02` -> `03` -> `04` (or schedule as a 4-task Serverless **Lakeflow Job**).
5. Query the Gold tables in **SQL Warehouse (2X-Small)** using `sql/gold_analytics_queries.sql`.

---

## Environment Configuration (`.env.example`)

| Variable | Default | Purpose |
| :--- | :--- | :--- |
| `RUNTIME_MODE` | `local` | `local` (Windows Delta paths) or `databricks` (Unity Catalog) |
| `RAW_LANDING_DIR` | `./data/landing` | Local raw landing folder |
| `LOCAL_DELTA_ROOT` | `./data/lakehouse` | Local Delta Bronze/Silver/Gold/Quarantine/Metadata root |
| `GDRIVE_SYNC_DIR` | *(empty)* | Optional Google Drive Desktop mirror path |
| `UC_CATALOG` / `UC_SCHEMA` | `workspace` / `voltstream` | Databricks Unity Catalog target namespace |
| `UC_RAW_VOLUME` | `/Volumes/workspace/default/raw_landing` | Databricks UC Volume raw staging path |
| `WATERMARK_LOOKBACK_HOURS` | `72` | Late-arrival lookback window in hours |
| `SKEW_SALT_FACTOR` | `8` | Salting bucket count (`0..N-1`) for skewed fleet joins |
| `VACUUM_RETENTION_HOURS` | `168` | Default Delta `VACUUM` retention window (7 days) |

---

## Repository Structure

```text
voltstream-medallion-lakehouse/
├── documentation/           # Phase plans, system architecture, handoffs, explanations & Why/How guide
├── docs/                    # Databricks Free Edition deployment runbook
├── notebooks/               # Thin Serverless Databricks notebooks (00..04)
├── scripts/                 # CLI runners: generate_batches.py, drive_sync.py, run_local_pipeline.py
├── sql/                     # Databricks SQL Warehouse analytical queries
├── src/voltstream/          # Modular core library (config, generator, ingestion, silver, optimization, gold, quality)
└── tests/                   # Unit, integration, E2E & Serverless AST compliance suites
```
