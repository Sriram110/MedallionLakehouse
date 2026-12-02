"""End-to-end Medallion Lakehouse tests + Databricks Serverless AST static compliance."""

from __future__ import annotations

import ast
from datetime import UTC, datetime

from pyspark.sql import SparkSession

from voltstream.config import PROJECT_ROOT, VoltStreamConfig
from voltstream.delta_io import read_delta
from voltstream.generator.synthetic_chaos import generate_all_batches
from voltstream.gold.marts_builder import (
    GOLD_DAILY_REVENUE,
    GOLD_FLEET_ANALYTICS,
    GOLD_STATION_SLA,
    build_all_gold_marts,
)
from voltstream.ingestion.bronze_loader import ingest_batch_to_bronze
from voltstream.ingestion.quarantine import QUARANTINE_TABLE
from voltstream.optimization.skew_lab import run_skew_benchmark_suite
from voltstream.optimization.storage_maintenance import (
    optimize_and_cluster_table,
    simulate_small_files_fragmentation,
)
from voltstream.quality.reconciliation import DQ_AUDIT_TABLE, verify_batch_reconciliation
from voltstream.silver.customers_cdc_scd2 import (
    SILVER_CUSTOMERS_SCD2,
    process_silver_customers_cdc,
)
from voltstream.silver.sessions_processor import SILVER_SESSIONS, process_silver_sessions
from voltstream.silver.stations_processor import SILVER_STATIONS, process_silver_stations

FORBIDDEN_SERVERLESS_ATTRS = {"rdd", "cache", "persist", "parallelize"}


def test_databricks_serverless_ast_compliance() -> None:
    """Static AST check: guarantee zero `.rdd`, `.cache()`, `.persist()`, or `parallelize`."""
    violations: list[str] = []
    for folder in (PROJECT_ROOT / "src", PROJECT_ROOT / "notebooks"):
        for py_file in sorted(folder.rglob("*.py")):
            tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
            for node in ast.walk(tree):
                if isinstance(node, ast.Attribute) and node.attr in FORBIDDEN_SERVERLESS_ATTRS:
                    violations.append(
                        f"{py_file.relative_to(PROJECT_ROOT)}:{node.lineno} uses '.{node.attr}'"
                    )
    assert violations == [], f"Databricks Serverless violations found: {violations}"


def test_full_batches_1_to_3_and_idempotent_rerun(
    spark: SparkSession,
    temp_config: VoltStreamConfig,
) -> None:
    generate_all_batches(temp_config.raw_landing_dir, seed=42, small_file_parts=16)

    schedule = (
        ("batch_001", datetime(2026, 11, 27, 12, 0, tzinfo=UTC)),
        ("batch_002", datetime(2026, 11, 29, 12, 0, tzinfo=UTC)),
        ("batch_003", datetime(2026, 11, 30, 12, 0, tzinfo=UTC)),
    )

    for batch_id, ingest_ts in schedule:
        ingest_batch_to_bronze(
            spark, temp_config, batch_id=batch_id, ingest_ts=ingest_ts, skip_if_batch_exists=True
        )
        process_silver_stations(spark, temp_config, batch_id=batch_id)
        process_silver_customers_cdc(spark, temp_config, batch_id=batch_id)
        sess_res = process_silver_sessions(spark, temp_config, batch_id=batch_id)
        build_all_gold_marts(
            spark,
            temp_config,
            impacted_dates=sess_res.impacted_event_dates if batch_id != "batch_001" else None,
        )
        dq = verify_batch_reconciliation(spark, temp_config, sess_res, raise_on_failure=True)
        assert dq.passed is True

    # Full idempotent re-run of all 3 batches yields exact same table counts
    for batch_id, ingest_ts in schedule:
        ingest_batch_to_bronze(
            spark, temp_config, batch_id=batch_id, ingest_ts=ingest_ts, skip_if_batch_exists=True
        )
        process_silver_stations(spark, temp_config, batch_id=batch_id)
        process_silver_customers_cdc(spark, temp_config, batch_id=batch_id)
        sess_rerun = process_silver_sessions(spark, temp_config, batch_id=batch_id)
        build_all_gold_marts(spark, temp_config, impacted_dates=sess_rerun.impacted_event_dates)

    assert read_delta(spark, temp_config, "silver", SILVER_STATIONS).count() == 22
    assert read_delta(spark, temp_config, "silver", SILVER_SESSIONS).count() == 8270
    assert read_delta(spark, temp_config, "silver", SILVER_CUSTOMERS_SCD2).count() == 117
    assert read_delta(spark, temp_config, "quarantine", QUARANTINE_TABLE).count() == 60
    assert read_delta(spark, temp_config, "metadata", DQ_AUDIT_TABLE).count() == 3

    # Skew Lab & Storage Optimization end-to-end check
    sessions_df = read_delta(spark, temp_config, "silver", SILVER_SESSIONS)
    customers_df = read_delta(spark, temp_config, "silver", SILVER_CUSTOMERS_SCD2).filter("is_current")
    skew_results, _ = run_skew_benchmark_suite(
        spark, temp_config, sessions_df, customers_df, salt_factor=8
    )
    assert len(skew_results) == 4

    simulate_small_files_fragmentation(spark, temp_config, "silver", SILVER_SESSIONS, num_partitions=16)
    opt = optimize_and_cluster_table(
        spark, temp_config, "silver", SILVER_SESSIONS, cluster_cols=("event_date", "station_id")
    )
    assert opt.post_files < opt.pre_files

    assert read_delta(spark, temp_config, "gold", GOLD_DAILY_REVENUE).count() > 0
    assert read_delta(spark, temp_config, "gold", GOLD_FLEET_ANALYTICS).count() > 0
    assert read_delta(spark, temp_config, "gold", GOLD_STATION_SLA).count() > 0
