# Phase 1 Handoff — Environment, Config, Synthetic Chaos Generator & Drive Bridge

**Completed by:** `Gemini 4 Hydrogen`  
**Date:** 2026-12-02  
**Status:** ✅ Complete

---

## What Was Built
- **Isolated Local Runtime (`.venv/` + `.tools/`):**
  - Created Python 3.12.9 virtual environment via `uv` with `pyspark==3.5.10`, `delta-spark==3.3.3`, `pandas==2.3.3`, `pyarrow==26.0.1`, `pydantic-settings==2.16.3`, `python-dotenv==1.2.4`, `pytest==9.2.0`, `ruff==0.17.6`, and editable install of `voltstream-medallion-lakehouse==0.1.0`.
  - Installed portable Eclipse Temurin JDK `17.0.21.1+2` into `.tools/jdk-17.0.21.1+2/`, Hadoop Windows utilities (`winutils.exe`, `hadoop.dll` for Hadoop 3.3.5 matching PySpark's bundled `hadoop-client-api-3.3.4.jar`) into `.tools/hadoop/bin/`, and cached Delta Lake JARs (`io.delta:delta-spark_2.12:3.3.3`) into `.tools/ivy2/`.
- **Git & Project Scaffold:**
  - Initialized Git on `main`, created `.gitignore`, `.env.example`, `pyproject.toml`, `requirements.txt`, and `src/voltstream/` subpackages (`generator/`, `ingestion/`, `silver/`, `optimization/`, `gold/`, `quality/`).
- **Dual-Runtime Config & Spark Factory:**
  - `src/voltstream/config.py`: `VoltStreamConfig` supporting `RUNTIME_MODE=local|databricks`, Unity Catalog paths, lookback hours (`72`), salt factor (`8`), and helper methods (`batch_landing_path`, `table_location`, `table_name`, `sql_table_ref`).
  - `src/voltstream/spark_session.py`: `get_spark_session` auto-configures `JAVA_HOME`, `HADOOP_HOME`, `PYSPARK_PYTHON`, `spark.jars.ivy`, `spark.driver.host=127.0.0.1`, Delta Lake 3.3.3 extensions, and `spark.sql.ansi.enabled=true` locally, while returning `SparkSession.getActiveSession()` cleanly on Databricks Serverless. Zero `.rdd` or `.cache()` calls.
- **Deterministic Chaos Generator & Staging Helpers:**
  - `src/voltstream/generator/synthetic_chaos.py` + `scripts/generate_batches.py`: Deterministic Batches 1–3 (`seed=42`) into `data/landing/`.
  - `scripts/drive_sync.py`: Optional Google Drive Desktop (`GDRIVE_SYNC_DIR`) sync + Databricks UC Volume staging helper (`local-first` active).
- **Tests (`tests/`):**
  - `tests/conftest.py`, `tests/unit/test_config_and_spark.py`, `tests/unit/test_synthetic_chaos.py`.

---

## Key Files Created / Modified
| File | Purpose |
| :--- | :--- |
| `.gitignore`, `.env.example`, `pyproject.toml`, `requirements.txt` | Repo hygiene, dependency pins, ruff & pytest config |
| `src/voltstream/config.py` | Dual-runtime typed settings & path/table resolvers |
| `src/voltstream/spark_session.py` | Serverless-safe local Delta & Databricks SparkSession builder |
| `src/voltstream/generator/synthetic_chaos.py` | Deterministic Batches 1–3 chaos generator (`stations`, `customers_cdc`, `charging_sessions`) |
| `scripts/generate_batches.py` | CLI generating `batch_001`, `batch_002`, `batch_003` + manifests |
| `scripts/drive_sync.py` | Optional Google Drive Desktop sync + Databricks UC Volume guide |
| `tests/conftest.py` | Session-scoped local Delta `spark` fixture and per-test `temp_config` |
| `tests/unit/test_config_and_spark.py` | Dual-runtime config, Delta + ANSI `try_cast` smoke check, Drive sync tests |
| `tests/unit/test_synthetic_chaos.py` | Batch determinism, skew ratio, CDC ops, late data, schema drift, corrupt rows tests |

---

## Architecture Decisions Made
1. **Local-First Raw Landing + Optional Drive Sync:** Per user approval, `data/landing/` is the primary raw landing path locally, with `scripts/drive_sync.py` kept optional for Google Drive Desktop backup/sync and Databricks UC Volume staging commands.
2. **Workspace-Contained Toolchain (`.tools/`):** Portable JDK 17, `winutils.exe`/`hadoop.dll`, and `.tools/ivy2` live inside `.tools/` (gitignored) so local Spark + Delta runs reproducibly without machine-wide installer prompts or external Ivy cache dependencies.
3. **JSON Lines for Raw Event/CDC Feeds + CSV for Stations:** `charging_sessions` and `customers_cdc` emit JSON Lines (`.json`) so malformed strings in Batch 3 (`"NaN_CORRUPT"`, `"$INVALID_AMT"`, `"2026-99-99T99:00:00Z"`) preserve raw values for Bronze ELT and ANSI `try_cast` validation in Phase 2.

---

## How Things Connect
- `scripts/generate_batches.py` invokes `voltstream.generator.synthetic_chaos.generate_all_batches(cfg.raw_landing_dir)` to populate `data/landing/batch_001`..`batch_003`.
- `# TODO Phase 2:` `src/voltstream/ingestion/bronze_loader.py` will read from `cfg.batch_landing_path(batch_id, dataset)` and write raw Bronze Delta tables to `cfg.table_location("bronze", ...)` (or UC managed tables on Databricks).
- `# TODO Phase 2:` `src/voltstream/ingestion/quarantine.py` will read Bronze rows and route ANSI `try_cast` / domain errors to `quarantine_records`.

---

## Database / Schema / Artifact State
- Generated raw batches on disk in `data/landing/` (gitignored):
  - `batch_001`: `stations_dim` (20 rows CSV), `customers_cdc` (100 `I` rows JSONL), `charging_sessions` (2,000 rows, 1 file).
  - `batch_002`: `customers_cdc` (20 `I`/`U`/`D` rows incl. multi-op `CUST-011`/`CUST-012` & no-op `CUST-030`), `charging_sessions` (5,000 rows: 150 intra-batch dupes, 200 late-arriving `2026-11-26` rows, 3,143 hot-key + 723 `NULL` rows + skewed dupes = ~79.7% skewed).
  - `batch_003`: `stations_dim` (3 rows: 2 new + 1 upgraded), `customers_cdc` (2 rows), `charging_sessions` (1,500 rows across 32 part files with `promo_code`, `grid_carbon_g_per_kwh`, and 60 corrupt rows across 6 failure classes).
- No Bronze/Silver/Gold Delta tables persisted in `data/lakehouse/` yet (Phase 2+).

---

## Environment / Config
- `.env.example` documents all config keys (`RUNTIME_MODE`, `RAW_LANDING_DIR`, `LOCAL_DELTA_ROOT`, `GDRIVE_SYNC_DIR`, `UC_CATALOG`, `UC_SCHEMA`, `UC_RAW_VOLUME`, `WATERMARK_LOOKBACK_HOURS`, `SKEW_SALT_FACTOR`, `JAVA_HOME`, `HADOOP_HOME`).
- `.venv` has all dependencies installed; `.tools/` holds JDK 17, Hadoop 3.3.5 `winutils`, and Ivy Delta 3.3.3 JARs.

---

## Known Issues / Incomplete Items
- **Windows Sandbox TCP Loopback:** Running Spark/Py4J locally binds a local TCP socket (`127.0.0.1`), which requires running outside the restrictive Windows sandbox (`BypassSandbox: true`); pure-Python unit tests and `ruff` run cleanly inside the sandbox.
- **No Cloud Execution Yet:** Databricks Free Edition notebooks are scheduled for Phase 5.

---

## What the Next Phase Needs to Know
1. Read `documentation/project_plan.md`, `documentation/system_architecture.md`, `documentation/task_checklist.md`, and this handoff before starting Phase 2.
2. Always invoke Python/pytest via `.venv\Scripts\python.exe -m pytest ...` (calling `.venv\Scripts\pytest.exe` directly failed collection due to Windows path handling).
3. Keep `spark.sql.ansi.enabled=true` in all tests! When reading raw JSON in Phase 2 (`bronze_loader.py`), read `charging_sessions` with an explicit all-`STRING` (or permissive string-typed) schema + `mode="PERMISSIVE"` / `columnNameOfCorruptRecord` or raw string fields so Spark never drops or crashes on Batch 3's `"NaN_CORRUPT"` / `"2026-99-99..."` strings before Quarantine sees them!
4. Note `spark.sql.streaming` / `input_file_name()` works cleanly locally and in Spark 3.5; on Databricks Serverless Unity Catalog, `F.input_file_name()` may behave differently from `F.col("_metadata.file_path")` — prefer `F.col("_metadata.file_path")` (supported in Spark 3.5+ AND Databricks UC!) with graceful fallback if needed.

---

## How to Verify This Phase Works
1. Lint & generate batches:
   ```powershell
   .venv\Scripts\python.exe -m ruff check src tests scripts
   .venv\Scripts\python.exe scripts\generate_batches.py
   ```
   Observed: `All checks passed!` and Batches 1–3 manifests generated (`2000`, `5000`, `1500` session rows).
2. Run unit test suite:
   ```powershell
   .venv\Scripts\python.exe -m pytest tests/unit
   ```
   Observed: `7 passed in 72.76s (0:01:12)`.
