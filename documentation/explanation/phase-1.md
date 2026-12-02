# Phase 1 Explanation — Local Spark/Delta Environment, Configuration & Synthetic Chaos Generator

## Summary of Previous Phase
In **Phase 0**, we designed the complete VoltStream Medallion Lakehouse blueprint (`project_plan.md`, `system_architecture.md`, and `task_checklist.md`). No code or datasets existed yet.

---

## What Was Done (Plain English)
1. **Set Up a Self-Contained Data Engineering Workstation:** We created a Python 3.12 virtual environment (`.venv/`) with PySpark 3.5.10 and Delta Lake 3.3.3, installed a portable Java 17 runtime (`JDK 17`) and Windows Hadoop helper binaries (`winutils.exe` + `hadoop.dll`) inside `.tools/`, and verified that local Spark can read and write Delta tables with strict **ANSI SQL mode** turned on.
2. **Built Dual-Runtime Configuration (`config.py` & `spark_session.py`):** Instead of hardcoding file paths, our configuration switches seamlessly between **local folders** (`data/landing/`, `data/lakehouse/`) and **Databricks Unity Catalog** (`/Volumes/...`, `workspace.voltstream.*`).
3. **Built the Synthetic Chaos Generator (`synthetic_chaos.py`):** Because we don't have a real corporate database, we wrote a deterministic generator that outputs 3 realistic raw batches (`batch_001`, `batch_002`, `batch_003`) simulating real production headaches:
   - **Batch 1:** Clean baseline data (20 EV stations, 100 customers, 2,000 charging sessions).
   - **Batch 2:** Extreme **data skew** (~80% of rows belong to 3 fleet accounts or `NULL` guest IDs), 150 duplicate session events, 200 **late-arriving** sessions dated 3 days earlier, and **CDC** updates + deletes (`I`/`U`/`D`).
   - **Batch 3:** **Schema drift** (two brand-new columns added mid-stream), 60 **corrupt rows** (text inside numeric fields, invalid timestamps, negative energy, missing IDs), and 32 tiny JSON files simulating the **small-files problem**.
4. **Added Optional Google Drive & Databricks Staging (`drive_sync.py`):** A helper script that can mirror local batches to/from Google Drive Desktop and print exact instructions for uploading batches into Databricks Unity Catalog Volumes.

---

## Why It Was Done
- **Why set up JDK 17 and `winutils.exe` locally?**  
  Even though you write PySpark in Python, Spark's execution engine runs on the **Java Virtual Machine (JVM)**, and Hadoop's file layer checks for `winutils.exe` on Windows. Installing them locally inside `.tools/` keeps your setup isolated and reproducible.
- **Why use JSON Lines instead of Parquet for raw chaotic feeds?**  
  Parquet strictly enforces column types at write time, so you couldn't store `"NaN_CORRUPT"` inside a numeric `kwh_delivered` column in the same file. JSON Lines lets real-world messy raw strings arrive naturally so our Bronze and Quarantine layers can catch them cleanly.
- **Why enable `spark.sql.ansi.enabled=true` locally?**  
  Databricks Free Edition Serverless turns ANSI mode ON by default. Turning it on locally ensures any unsafe type cast blows up during tests on your laptop rather than surprising you later in the cloud.

---

## Key Concepts Explained
- **Determinism (`seed=42`):** Generating fake data with a fixed random seed guarantees that running the generator twice produces byte-for-byte identical files. That makes automated testing reliable.
- **Zipfian + `NULL` Data Skew:** In real EV fleets, a handful of mega-customers (like Amazon or UPS) generate 60–70% of all sessions, and anonymous guest drivers have `NULL` customer IDs. All `NULL`s hash to the exact same Spark partition, creating huge bottlenecks unless handled carefully.
- **CDC (`I`/`U`/`D`):** Change Data Capture logs don't just give you a table snapshot—they give you an ordered event stream (`op_seq`) showing **Inserts**, **Updates**, and **Deletes** as customers upgrade tiers or close accounts.
- **Schema Drift:** Upstream teams frequently add new fields (`promo_code`, `grid_carbon_g_per_kwh`) without warning. A good Lakehouse handles new columns gracefully instead of failing overnight jobs.

---

## Step-by-Step Conceptual Walkthrough
1. `scripts/generate_batches.py` reads `RAW_LANDING_DIR` from `src/voltstream/config.py`.
2. `generate_all_batches()` creates `data/landing/batch_001/`, `batch_002/`, and `batch_003/` containing `charging_sessions/*.json`, `customers_cdc/*.json`, `stations_dim/*.csv`, and a `manifest.json` summary per batch.
3. Optionally, `scripts/drive_sync.py` copies those landing batches to a Google Drive folder or prints upload steps for Databricks UC Volumes.
4. `tests/conftest.py` boots a local Spark + Delta session via `src/voltstream/spark_session.py`, and `tests/unit/` verifies all config resolvers, Delta + ANSI `try_cast` behavior, Drive sync, and all injected chaos counts.
