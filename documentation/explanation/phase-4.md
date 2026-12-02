# Phase 4 Explanation — Skew Mitigation Lab, Storage Compaction, Gold Marts & DQ Gate

## Summary of Previous Phase
In **Phase 3**, we transformed Bronze tables into clean, deduplicated Silver Delta tables (`silver_charging_sessions`, `silver_stations`, and `silver_customers_scd2`) with 72-hour watermarking, late-arrival handling, and full SCD Type 2 customer history.

---

## What Was Done (Plain English)
1. **Built the Skew Mitigation Lab (`skew_lab.py`):** Measured how skewed keys (`CUST-001`..`003` + `NULL` guests making up ~80% of Batch 2) pile unevenly onto Spark partitions, then benchmarked 4 strategies side by side—**Baseline**, **Broadcast Hash Join**, **AQE Skew Join**, and **Pure-DF Key Salting + `NULL` Isolation**—proving all 4 produce identical dollar & kWh totals while salting spreads the workload evenly.
2. **Built Storage Compaction (`storage_maintenance.py`):** Simulated the "small-files problem" (24 tiny Parquet files inside a Delta table) and ran Delta `OPTIMIZE` (+ Liquid Clustering / `ZORDER` + `VACUUM`), cutting file count by over 50%.
3. **Built Gold Analytical Marts (`marts_builder.py`):** Produced 3 business-ready tables (`gold_daily_revenue_kpis`, `gold_fleet_skew_analytics`, `gold_station_utilization_sla`) supporting fast partial date recomputation (`replaceWhere`) when late data arrives.
4. **Built the Reconciliation & DQ Gate (`reconciliation.py`):** Automatically checks that **zero rows went missing** (`Bronze == Silver Valid + Duplicates Dropped + Quarantined`) and that Gold totals match Silver before approving promotion.

---

## Why It Was Done
- **Why not just rely on Spark's built-in AQE or `.rdd` salting?**  
  First, Databricks Free Edition Serverless forbids `.rdd` and `.cache()`, so classic RDD salting breaks in the cloud. Second, `NULL` keys (`customer_id IS NULL`) never distribute evenly in standard joins unless explicitly isolated. Pure-DataFrame salting (`floor(rand() * N)` + `explode(sequence(...))` + `NULL` isolation) works everywhere.
- **Why did our Reconciliation Gate catch a real bug during testing?**  
  When Batch 2 arrived with late corrections for Batch 1 sessions, 11 sessions had their `event_date` shift to `2026-11-26`. Without capturing their *old* dates before `MERGE`, `replaceWhere` recomputed `2026-11-26` while leaving old totals on `2026-11-25`/`27` (`6841` instead of `6830`)! That is exactly why automated cross-layer reconciliation exists in production lakehouses.

---

## Key Concepts Explained
- **Key Salting (`0..N-1`) & Dimension Explosion:**  
  Instead of sending 3,000 `CUST-001` rows to 1 worker, you attach a random number `0..7` (`CUST-001_0` .. `CUST-001_7`) so 8 workers process 375 rows each. On the small customer table, you duplicate `CUST-001` 8 times (`explode(sequence(0, 7))`) so every salted session still matches cleanly—then sum the 8 partial subtotals into one final number.
- **Broadcast Hash Join (`F.broadcast`):**  
  When one table is tiny (like 110 customers or 22 stations), Spark copies the entire small table to every worker so the giant sessions table never needs to shuffle across the network.
- **Small Files Problem & `OPTIMIZE` / Liquid Clustering:**  
  Streaming and frequent micro-batches write thousands of tiny 5 KB files, making queries slow just opening file headers. `OPTIMIZE` compacts tiny files into larger, well-ordered Parquet files, and `VACUUM` cleans up obsolete historical files safely past the retention window.

---

## Step-by-Step Conceptual Walkthrough
1. `skew_lab.py` profiles `spark_partition_id()` counts, runs all 4 join/aggregation strategies, asserts identical outputs, and writes timing + skew ratios to `meta_skew_benchmarks`.
2. `storage_maintenance.py` inspects `DESCRIBE DETAIL`, compacts fragmented files via `OPTIMIZE`, and reports pre/post file counts.
3. `marts_builder.py` updates affected dates in `gold_daily_revenue_kpis` via `replaceWhere`, builds `gold_fleet_skew_analytics` with salted + `NULL`-isolated aggregation, and builds `gold_station_utilization_sla`.
4. `reconciliation.py` validates row conservation and Gold totals and logs pass/fail audit rows into `meta_dq_audit`.
