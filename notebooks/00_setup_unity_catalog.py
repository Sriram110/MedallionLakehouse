# Databricks notebook source
# MAGIC %md
# MAGIC # 00 — Setup Unity Catalog Schema & Raw Landing Volume
# MAGIC Thin Databricks Free Edition Serverless bootstrapper.

# COMMAND ----------
from notebooks._bootstrap import ensure_repo_src_on_path

ensure_repo_src_on_path()

from voltstream.config import VoltStreamConfig
from voltstream.spark_session import get_spark_session

# COMMAND ----------
dbutils.widgets.text("uc_catalog", "workspace", "Unity Catalog Name")
dbutils.widgets.text("uc_schema", "voltstream", "Target Schema")
dbutils.widgets.text("uc_volume_schema", "default", "Landing Volume Schema")
dbutils.widgets.text("uc_volume_name", "raw_landing", "Landing Volume Name")

uc_catalog = dbutils.widgets.get("uc_catalog")
uc_schema = dbutils.widgets.get("uc_schema")
vol_schema = dbutils.widgets.get("uc_volume_schema")
vol_name = dbutils.widgets.get("uc_volume_name")

cfg = VoltStreamConfig(
    runtime_mode="databricks",
    uc_catalog=uc_catalog,
    uc_schema=uc_schema,
    uc_raw_volume=f"/Volumes/{uc_catalog}/{vol_schema}/{vol_name}",
)
spark = get_spark_session(config=cfg)

# COMMAND ----------
spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{uc_catalog}`.`{uc_schema}`")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{uc_catalog}`.`{vol_schema}`")
spark.sql(f"CREATE VOLUME IF NOT EXISTS `{uc_catalog}`.`{vol_schema}`.`{vol_name}`")

print(f"Ready: schema `{uc_catalog}`.`{uc_schema}` and volume `{cfg.uc_raw_volume}`")
