# Phase 3 Explanation — Silver Layer: Deduplication, Watermarks, Late Data & CDC/SCD Type 2

## Summary of Previous Phase
In **Phase 2**, we built the Bronze ELT layer (loading raw JSON/CSV safely as strings with schema evolution) and the Quarantine Dead-Letter Queue (diverting corrupt ANSI/domain rows cleanly without crashing).

---

## What Was Done (Plain English)
1. **Built the Watermark State Tracker (`watermark_manager.py`):** Tracks the latest ingestion timestamp processed (`meta_watermarks`) and automatically rewinds by a **72-hour lookback window** on incremental runs so late-arriving data isn't missed.
2. **Built Conformed `silver_stations` (`stations_processor.py`):** Upserts charging station metadata cleanly (adding 2 new stations in Batch 3 and upgrading `STN-005` to `350 kW`).
3. **Built `silver_charging_sessions` (`sessions_processor.py`):** Removes the 150 intra-batch duplicates from Batch 2 using `ROW_NUMBER()`, applies late-arriving Batch 2 corrections to Batch 1 sessions via Delta `MERGE INTO`, and ignores stale re-runs so older data never overwrites newer updates.
4. **Built `silver_customers_scd2` (`customers_cdc_scd2.py`):** Reads CDC `I`/`U`/`D` change logs, keeps only the final transition when a customer changes twice in one batch (`CUST-011` and `CUST-012`), skips fake updates where nothing actually changed (`CUST-030`), marks deleted customers (`CUST-020`/`021`), and keeps an accurate audit timeline (`effective_from` → `effective_to`, `is_current`) using a single atomic Delta `MERGE`.

---

## Why It Was Done
- **Why use a 72-hour lookback window + `MERGE` instead of just `WHERE _ingest_ts > watermark`?**  
  In real EV networks, an offline charging station can regain internet days later and upload sessions whose `event_ts` belongs to 3 days ago. Filtering with a lookback window catches late events, and `MERGE INTO` ensures already-processed rows in that window update cleanly instead of duplicating.
- **Why use a `row_hash` in SCD Type 2?**  
  Upstream CDC streams often emit redundant `"U"` events even when no tracked column changed (`CUST-030`). Hashing business attributes prevents creating useless duplicate history rows.
- **Why guard with `op_seq > last_op_seq`?**  
  If Batch 2 accidentally runs twice, checking sequence numbers ensures old CDC events are ignored so history never corrupts.

---

## Key Concepts Explained
- **Idempotency:** Running the exact same pipeline step 1 time or 10 times produces the exact same Silver tables—no duplicate rows, no double-closed SCD2 records.
- **Intra-Batch Deduplication (`ROW_NUMBER()`):** Grouping rows by `session_id` and ranking by `_ingest_ts DESC, event_ts DESC` guarantees one deterministic winner per session before `MERGE` (required by Delta Lake, which fails if two source rows match the same target key).
- **SCD Type 2 Single-MERGE (`merge_key` Trick):** By putting `customer_id` on the "expire old row" copy and `NULL` on the "insert new row" copy, one atomic Delta `MERGE` closes yesterday's version and opens today's version in the same transaction.

---

## Step-by-Step Conceptual Walkthrough
1. `process_silver_stations` deduplicates `bronze_stations` and merges into `silver_stations`.
2. `process_silver_sessions` reads new/lookback Bronze sessions, removes invalid rows via Phase 2's Quarantine validator, deduplicates by `session_id`, merges into `silver_charging_sessions`, records impacted dates (including `2026-11-26`), and advances `meta_watermarks`.
3. `process_silver_customers_cdc` collapses CDC operations per customer, computes `row_hash`, filters `op_seq > last_op_seq`, stages changes into `_stg_customers_cdc_merge`, and runs the atomic SCD2 `MERGE` into `silver_customers_scd2`.
