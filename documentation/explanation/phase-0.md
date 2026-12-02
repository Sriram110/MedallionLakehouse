# Phase 0 Explanation — Designing the VoltStream Medallion Lakehouse

## Summary of Previous Phase
This is **Phase 0**, the very beginning of the project. No application code or data tables exist yet. Before writing a single line of PySpark, we audited your Windows environment and designed the full blueprint, folder structure, data schemas, and execution checklist.

---

## What Was Done (Plain English)
1. **Picked a realistic enterprise domain (`VoltStream`):** Instead of building a simple CSV-to-table demo or copying a migration project, we designed an EV Charging, Fleet Energy & Retail Analytics platform. It includes charging sessions (fact events), customer accounts (changing dimensions), and charging stations (reference dimensions).
2. **Designed a "Dual-Runtime" Architecture:** You only have your local Windows laptop, Google Drive, and **Databricks Free Edition**. We structured the project so that every transformation runs identically **both locally** (for fast, free automated testing) and **on Databricks Free Edition** (for real cloud Lakehouse execution).
3. **Mapped Out Market-Essential DE Scenarios:** We locked in exact designs for Medallion layers (`Bronze -> Silver + Quarantine -> Gold`), **Data Skew**, **CDC + SCD Type 2**, **Late-Arriving Data + Watermarks**, **Schema Evolution**, **ANSI SQL Safety**, **Small-File Compaction (`OPTIMIZE`/Liquid Clustering)**, and **Data Quality Reconciliation**.
4. **Created the Master Blueprints:** All architectural decisions, table schemas, and the 5-phase checklist are now documented inside `documentation/`.

---

## Why It Was Done
- **Why design around Databricks Free Edition limits upfront?**  
  Databricks Free Edition runs on **Serverless Compute (Spark Connect)**. Unlike traditional Spark clusters, Serverless Compute forbids low-level `.rdd` calls and `.cache()`, enforces strict **ANSI SQL mode** (bad casts crash the job instead of quietly becoming `NULL`), and restricts outbound internet (so Databricks can't talk straight to Google Drive). Designing around these rules on Day 1 ensures we never build code locally that later breaks on Databricks.
- **Why build a Synthetic Chaos Generator?**  
  Real-world data breaks in messy ways—duplicate records, 3-day-late uploads, deleted customers, and 80% of rows hammering one hot key. Because we don't have a live corporate database, generating controlled "chaos batches" lets us **prove** our engineering fixes actually work.

---

## Key Concepts Explained

- **Medallion Architecture (`Bronze` → `Silver` → `Gold`):**  
  Think of a water filtration plant:
  - **Bronze (Raw Intake):** Keeps an exact copy of incoming muddy water (raw files + timestamp/filename tags) so you never lose source evidence.
  - **Quarantine (Filter Screen):** Catches broken glass or toxic debris (corrupt rows, impossible negative prices, unparseable timestamps) and sets them aside for inspection instead of breaking the pipes.
  - **Silver (Clean Water):** Purified, deduplicated, standardized tables with full customer history (**SCD Type 2**).
  - **Gold (Bottled Products):** Ready-to-serve business metrics (daily revenue, fleet usage, station health) optimized for fast dashboards.

- **ETL vs. ELT:**  
  - **ELT (Extract → Load → Transform)** is used from Raw Landing → Bronze: load raw data into the lakehouse *first* without fragile transformations.
  - **ETL (Extract → Transform → Load)** is used from Bronze → Silver/Gold: clean, deduplicate, join, and validate data before publishing clean tables.

- **Data Skew (The "10-Lane Highway With 1 Blocked Lane" Problem):**  
  Imagine 10 cashiers at a supermarket, and 80% of customers line up behind Cashier #1 (e.g., one mega-fleet customer or `NULL` guest sessions). The other 9 cashiers finish in seconds while everyone waits on Cashier #1. **Salting** splits that giant line into 10 smaller sub-lines (`customer_id + random_0_to_9`) so all cashiers finish together.

- **SCD Type 2 (Slowly Changing Dimension Type 2):**  
  If a customer upgrades from `STANDARD` to `ENTERPRISE_FLEET` in March, you shouldn't overwrite January's history—otherwise January revenue looks like it came from an Enterprise account. SCD Type 2 closes the old row (`effective_to = March`, `is_current = false`) and opens a new row (`is_current = true`), preserving an exact audit timeline.

---

## Step-by-Step Conceptual Walkthrough
1. **Batch Generation (`src/voltstream/generator/`):** Python scripts will produce Batches 1, 2, and 3 into local storage (optionally synced via Google Drive).
2. **Staging (`scripts/drive_sync.py` / UC Volume):** Locally, Spark reads straight from `data/landing/`. On Databricks, you upload those raw files into a Unity Catalog Volume (`/Volumes/...`).
3. **Ingestion (`bronze_loader.py` + `quarantine.py`):** Raw files append to Bronze; invalid rows split safely into `quarantine_records`.
4. **Refinement (`silver/`):** Watermarks select new + 72-hour lookback rows; duplicates collapse; Delta `MERGE INTO` updates `silver_charging_sessions` and maintains SCD Type 2 history in `silver_customers_scd2`.
5. **Optimization & Serving (`optimization/` + `gold/` + `quality/`):** Skew-safe joins/aggregations build Gold tables, `OPTIMIZE` compacts tiny files, and the Reconciliation Gate verifies zero unexplained row loss (`Bronze == Silver Valid + Deduped + Quarantine`).
