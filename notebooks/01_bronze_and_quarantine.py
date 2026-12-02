# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Bronze ELT Ingestion (String-Safe + Schema Evolution)
# MAGIC Reads raw batches from the Unity Catalog Volume into append-only Bronze Delta tables.

# COMMAND ----------
from notebooks._bootstrap import ensure_repo_src_on_path

ensure_repo_src_on_path()

from voltstream.config import VoltStreamConfig
from voltstream.ingestion.bronze_loader import ingest_batch_to_bronze
from voltstream.spark_session import get_spark_session

# COMMAND ----------
dbutils.widgets.text("batch_id", "batch_001", "Batch ID (batch_001 | batch_002 | batch_003)")
dbutils.widgets.text("uc_catalog", "workspace", "Unity Catalog Name")
dbutils.widgets.text("uc_schema", "voltstream", "Target Schema")
dbutils.widgets.text("uc_raw_volume", "/Volumes/workspace/default/raw_landing", "UC Raw Volume")

batch_id = dbutils.widgets.get("batch_id")
cfg = VoltStreamConfig(
    runtime_mode="databricks",
    uc_catalog=dbutils.widgets.get("uc_catalog"),
    uc_schema=dbutils.widgets.get("uc_schema"),
    uc_raw_volume=dbutils.widgets.get("uc_raw_volume"),
)
spark = get_spark_session(config=cfg)

# COMMAND ----------
results = ingest_batch_to_bronze(spark=spark, cfg=cfg, batch_id=batch_id, skip_if_batch_exists=True)
for r in results:
    print(f"[{r.batch_id}] {r.dataset} -> {r.bronze_table}: {r.rows_ingested} rows ({r.columns_count} cols)")
