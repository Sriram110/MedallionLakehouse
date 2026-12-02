# Phase 2 Explanation — Bronze Layer, Schema Evolution & ANSI-Safe Quarantine

## Summary of Previous Phase
In **Phase 1**, we configured our local Python + JDK 17 + Spark + Delta Lake environment and built the synthetic generator that creates Batches 1–3 (including skew, CDC changes, late arrivals, schema drift, and corrupt records).

---

## What Was Done (Plain English)
1. **Built the Shared Delta Storage Bridge (`delta_io.py`):** Created one clean helper so every table read and write works identically whether storing files locally in `data/lakehouse/` or saving Unity Catalog tables in Databricks.
2. **Built the Bronze ELT Loader (`bronze_loader.py`):** Reads raw incoming JSON and CSV batches **as strings** without risky early type casting, tags every row with tracking metadata (`_batch_id`, `_ingest_ts`, `_source_file`, and full `_raw_payload_json`), and appends them to Bronze Delta tables with `mergeSchema=true` so unexpected new columns don't break the pipeline.
3. **Built the ANSI-Safe Quarantine Router (`quarantine.py`):** Inspects Bronze rows with `try_cast` and business rules. Good rows get cleanly typed and passed forward; bad rows (like `"NaN_CORRUPT"` energy, invalid timestamps, negative amounts, or missing IDs) are safely diverted into `quarantine_records` with clear diagnostic tags instead of crashing the job.

---

## Why It Was Done
- **Why load Bronze as raw strings (ELT) instead of casting immediately (ETL)?**  
  Suppose Batch 3 arrives at 2:00 AM with `"NaN_CORRUPT"` inside `kwh_delivered`. Under Databricks Serverless **ANSI SQL mode**, trying to cast that string straight to a decimal aborts the entire job and drops all 1,440 valid records in the same batch! Loading raw strings to Bronze first preserves all evidence, and `try_cast` lets us isolate only the 60 broken rows.
- **Why make `quarantine_records` use `MERGE` instead of `append`?**  
  If an engineer retries a failed pipeline run twice, a plain `append` would put 120 duplicate error rows into Quarantine instead of 60. Using a deterministic `quarantine_id` + Delta `MERGE` keeps Quarantine clean and idempotent.

---

## Key Concepts Explained
- **ANSI SQL Mode (`try_cast` vs `cast`):**  
  Classic Spark silently turned `"abc"` into `NULL` on `cast("abc" as int)`. Modern **ANSI mode** (enabled by default in Databricks Serverless) throws a hard runtime error so bad data never sneaks through silently. Using `try_cast(...)` explicitly says: *"Try to convert this safely; return `NULL` if it fails so my Quarantine filter can catch and log the exact failure."*
- **Schema Evolution (`mergeSchema=true`):**  
  When Batch 3 introduces `promo_code` and `grid_carbon_g_per_kwh`, Delta Lake automatically widens the Bronze table schema—filling older Batch 1 and 2 rows with `NULL` for the new columns rather than rejecting the batch.
- **Dead-Letter Queue (DLQ / Quarantine):**  
  Like a post office setting aside letters with unreadable addresses instead of shutting down mail sorting for the whole city, `quarantine_records` holds bad payloads with exact error reasons (`ANSI_CAST_ERROR:event_ts`, `NEGATIVE_AMOUNT`, `MISSING_PK`) so engineers can fix upstream bugs without delaying valid analytics.

---

## Step-by-Step Conceptual Walkthrough
1. `ingest_batch_to_bronze()` reads raw JSON/CSV from `data/landing/<batch_id>/` using `primitivesAsString=true`.
2. `_attach_bronze_audit_columns()` snapshots the raw row into `_raw_payload_json` and adds `_batch_id`, `_ingest_ts`, and `_source_file`.
3. `write_delta(..., mode="append", merge_schema=True)` appends raw rows into `bronze_charging_sessions`, `bronze_customers_cdc`, and `bronze_stations`.
4. `validate_and_quarantine_sessions()` runs `try_cast` and domain rules on the batch, merges any failed rows into `quarantine_records`, and returns a clean, strongly typed `valid_df` ready for **Phase 3 (Silver)**.
