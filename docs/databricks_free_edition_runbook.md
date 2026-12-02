# Databricks Free Edition Deployment Runbook

This guide explains how to run **VoltStream Medallion Lakehouse** on **Databricks Free Edition** (`Serverless Compute`, `Unity Catalog Volumes`, `Lakeflow Jobs`, and `SQL Warehouse 2X-Small`).

---

## 1. Platform Constraints Designed Into This Codebase
Databricks Free Edition runs strictly on **Serverless Compute (Spark Connect)**:
- **No `.rdd`, `.cache()`, or `.persist()`:** Verified via automated AST static tests (`tests/e2e/test_full_medallion_pipeline.py`).
- **ANSI SQL Mode ON by default:** Handled safely via `primitivesAsString=true` Bronze ELT + `try_cast` Quarantine routing.
- **No direct Google Drive / outbound internet mounts:** Raw batches are generated locally (and optionally synced to Google Drive via `scripts/drive_sync.py`), then uploaded into a **Unity Catalog Volume**.
- **Max 5 concurrent Lakeflow job tasks:** Our workflow uses 4 sequential tasks (`01 -> 02 -> 03 -> 04`), well within Free Edition limits.

---

## 2. Step 1 — Generate & Stage Raw Batches into Unity Catalog Volume

1. Generate Batches 1–3 locally on Windows:
   ```powershell
   .venv\Scripts\python.exe scripts\generate_batches.py
   ```
   *(Optional)* Sync to/from Google Drive Desktop (`G:\My Drive\voltstream_raw`):
   ```powershell
   .venv\Scripts\python.exe scripts\drive_sync.py --direction push --drive-dir "G:\My Drive\voltstream_raw"
   ```

2. Create the Unity Catalog Volume in Databricks:
   - Connect this repository to Databricks via **Workspace -> Git Folders** (pointing to your GitHub repo).
   - Open and run `notebooks/00_setup_unity_catalog.py` using **Serverless Compute**.
   - This creates `workspace.voltstream` and `/Volumes/workspace/default/raw_landing`.

3. Upload raw folders (`batch_001/`, `batch_002/`, `batch_003/`) from `data/landing/` (or your synced Google Drive folder):
   - **Catalog Explorer UI (simplest on Free Edition, up to 5 GB/file):**
     `Catalog` -> `workspace` -> `default` -> `Volumes` -> `raw_landing` -> **Upload to this volume** -> upload `batch_001`, `batch_002`, and `batch_003`.
   - **Or via Databricks CLI (if PAT/OAuth auth is enabled):**
     Run `.venv\Scripts\python.exe scripts\drive_sync.py --direction uc-guide` to print exact `databricks fs cp -r` commands.

---

## 3. Step 2 — Run Notebooks Manually OR as a 4-Task Lakeflow Job

### Option A: Interactive Batch-by-Batch Run (Recommended for Interview Demo)
Run notebooks in order for `batch_id = batch_001`, then `batch_002`, then `batch_003`:
1. `notebooks/01_bronze_and_quarantine.py` (`batch_id=batch_001`)
2. `notebooks/02_silver_cdc_scd2_and_sessions.py` (`batch_id=batch_001`)
3. `notebooks/04_gold_marts_and_dq_gate.py`
4. Repeat steps 1–3 for `batch_002` (observe skew, 150 dupes, 200 late arrivals, CDC `I/U/D`) and `batch_003` (observe schema drift + 60 Quarantine rows).
5. Run `notebooks/03_skew_lab_and_storage_optimize.py` to record 4-way skew benchmarks (`meta_skew_benchmarks`) and execute `OPTIMIZE` / Liquid Clustering.

### Option B: Lakeflow Job (4 Tasks — Within Free Edition 5-Task Cap)
In Databricks **Workflows -> Jobs -> Create Job**:
- **Compute:** Select **Serverless** on all tasks.
- **Task 1 (`01_bronze`):** `notebooks/01_bronze_and_quarantine.py` (param `batch_id={{job.parameters.batch_id}}`)
- **Task 2 (`02_silver_cdc_scd2_and_sessions`):** Depends on Task 1.
- **Task 3 (`03_skew_and_optimize`):** Depends on Task 2.
- **Task 4 (`04_gold_and_dq_gate`):** Depends on Task 2 & Task 3 (`silver_task_name=02_silver_cdc_scd2_and_sessions`).

---

## 4. Step 3 — Query Gold Marts on Databricks SQL Warehouse
Open **SQL Editor**, select your **Serverless SQL Warehouse (2X-Small)**, and run the queries in `sql/gold_analytics_queries.sql` to inspect revenue KPIs, fleet skew distribution, SCD2 timelines, Quarantine root causes, and DQ audit logs.
