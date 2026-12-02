# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Serverless-Safe Skew Lab & Storage Optimization (OPTIMIZE / Liquid Clustering)
# MAGIC Runs 4-way skew mitigation benchmarks and compacts Silver Delta files.

# COMMAND ----------
from notebooks._bootstrap import ensure_repo_src_on_path

ensure_repo_src_on_path()

from voltstream.config import VoltStreamConfig
from voltstream.delta_io import read_delta
from voltstream.gold.marts_builder import _conformed_latest_customers
from voltstream.optimization.skew_lab import run_skew_benchmark_suite
from voltstream.optimization.storage_maintenance import optimize_and_cluster_table
from voltstream.silver.customers_cdc_scd2 import SILVER_CUSTOMERS_SCD2
from voltstream.silver.sessions_processor import SILVER_SESSIONS
from voltstream.spark_session import get_spark_session

# COMMAND ----------
dbutils.widgets.text("uc_catalog", "workspace", "Unity Catalog Name")
dbutils.widgets.text("uc_schema", "voltstream", "Target Schema")
dbutils.widgets.text("salt_factor", "8", "Key Salting Factor")

cfg = VoltStreamConfig(
    runtime_mode="databricks",
    uc_catalog=dbutils.widgets.get("uc_catalog"),
    uc_schema=dbutils.widgets.get("uc_schema"),
    skew_salt_factor=int(dbutils.widgets.get("salt_factor")),
)
spark = get_spark_session(config=cfg)

# COMMAND ----------
sessions_df = read_delta(spark, cfg, "silver", SILVER_SESSIONS)
customers_df = _conformed_latest_customers(read_delta(spark, cfg, "silver", SILVER_CUSTOMERS_SCD2))

results, _ = run_skew_benchmark_suite(
    spark=spark,
    cfg=cfg,
    sessions_df=sessions_df,
    customers_df=customers_df,
    salt_factor=cfg.skew_salt_factor,
    persist_metrics=True,
)
for r in results:
    print(f"{r.strategy:35s} | skew_ratio={r.skew_ratio:6.2f} | max_part={r.max_partition_rows:5d} | {r.duration_ms} ms")

opt_report = optimize_and_cluster_table(
    spark=spark,
    cfg=cfg,
    layer="silver",
    table_name=SILVER_SESSIONS,
    cluster_cols=("event_date", "station_id"),
)
print(
    f"Storage Optimize ({opt_report.strategy_applied}): "
    f"{opt_report.pre_files} -> {opt_report.post_files} files ({opt_report.file_reduction_pct}% reduction)"
)
