# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Silver Layer: Deduplication, CDC/SCD Type 2, Watermarking & Quarantine
# MAGIC Processes stations, customer CDC (`I/U/D` SCD2), and charging sessions with 72h lookback.

# COMMAND ----------
import json

from notebooks._bootstrap import ensure_repo_src_on_path

ensure_repo_src_on_path()

from voltstream.config import VoltStreamConfig
from voltstream.silver.customers_cdc_scd2 import process_silver_customers_cdc
from voltstream.silver.sessions_processor import process_silver_sessions
from voltstream.silver.stations_processor import process_silver_stations
from voltstream.spark_session import get_spark_session

# COMMAND ----------
dbutils.widgets.text("batch_id", "batch_001", "Batch ID (or blank for watermark window)")
dbutils.widgets.text("uc_catalog", "workspace", "Unity Catalog Name")
dbutils.widgets.text("uc_schema", "voltstream", "Target Schema")

raw_batch_id = dbutils.widgets.get("batch_id").strip()
batch_id = raw_batch_id or None

cfg = VoltStreamConfig(
    runtime_mode="databricks",
    uc_catalog=dbutils.widgets.get("uc_catalog"),
    uc_schema=dbutils.widgets.get("uc_schema"),
)
spark = get_spark_session(config=cfg)

# COMMAND ----------
stn_res = process_silver_stations(spark, cfg, batch_id=batch_id)
cdc_res = process_silver_customers_cdc(spark, cfg, batch_id=batch_id)
sess_res = process_silver_sessions(spark, cfg, batch_id=batch_id)

print(f"Stations: total={stn_res.silver_total_rows}")
print(f"Customers SCD2: versions={cdc_res.silver_total_versions}, active={cdc_res.silver_active_customers}")
print(
    f"Sessions: bronze={sess_res.bronze_rows}, valid={sess_res.valid_rows}, "
    f"deduped={sess_res.deduped_rows}, quarantined={sess_res.quarantined_rows}, "
    f"silver_total={sess_res.silver_total_rows}"
)

# Pass batch reconciliation payload cleanly to downstream Lakeflow task
dbutils.jobs.taskValues.set(
    key="sessions_result",
    value=json.dumps(
        {
            "batch_id": sess_res.batch_id,
            "bronze_rows": sess_res.bronze_rows,
            "valid_rows": sess_res.valid_rows,
            "deduped_rows": sess_res.deduped_rows,
            "quarantined_rows": sess_res.quarantined_rows,
            "silver_total_rows": sess_res.silver_total_rows,
            "impacted_event_dates": sess_res.impacted_event_dates,
        }
    ),
)
