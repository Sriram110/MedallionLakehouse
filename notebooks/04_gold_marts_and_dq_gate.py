# Databricks notebook source
# MAGIC %md
# MAGIC # 04 — Gold Analytical Marts & Cross-Layer Reconciliation Gate
# MAGIC Builds Gold KPIs (with impacted-date recomputation) and halts on DQ failures.

# COMMAND ----------
import json

from notebooks._bootstrap import ensure_repo_src_on_path

ensure_repo_src_on_path()

from voltstream.config import VoltStreamConfig
from voltstream.gold.marts_builder import build_all_gold_marts
from voltstream.quality.reconciliation import verify_batch_reconciliation
from voltstream.silver.sessions_processor import SessionsProcessResult
from voltstream.spark_session import get_spark_session

# COMMAND ----------
dbutils.widgets.text("uc_catalog", "workspace", "Unity Catalog Name")
dbutils.widgets.text("uc_schema", "voltstream", "Target Schema")
dbutils.widgets.text("silver_task_name", "02_silver_cdc_scd2_and_sessions", "Upstream Lakeflow Task Name")

cfg = VoltStreamConfig(
    runtime_mode="databricks",
    uc_catalog=dbutils.widgets.get("uc_catalog"),
    uc_schema=dbutils.widgets.get("uc_schema"),
)
spark = get_spark_session(config=cfg)

# COMMAND ----------
raw_task_json = dbutils.jobs.taskValues.get(
    taskKey=dbutils.widgets.get("silver_task_name"),
    key="sessions_result",
    default="",
    debugValue="",
)

impacted_dates = None
session_res = None
if raw_task_json:
    payload = json.loads(raw_task_json)
    impacted_dates = payload.get("impacted_event_dates") or None
    session_res = SessionsProcessResult(**payload)

gold_res = build_all_gold_marts(spark=spark, cfg=cfg, impacted_dates=impacted_dates)
print(
    f"Gold Built: daily_revenue={gold_res.daily_revenue_rows}, "
    f"fleet={gold_res.fleet_analytics_rows}, station_sla={gold_res.station_sla_rows}"
)

if session_res is not None:
    dq_report = verify_batch_reconciliation(spark=spark, cfg=cfg, session_result=session_res)
    print(f"DQ Reconciliation Gate PASSED: {dq_report.details}")
