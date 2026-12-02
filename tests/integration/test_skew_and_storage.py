"""Integration tests for Serverless-safe Skew Mitigation Lab and Delta storage optimization."""

from __future__ import annotations

from datetime import UTC, datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from voltstream.config import VoltStreamConfig
from voltstream.delta_io import read_delta
from voltstream.generator.synthetic_chaos import generate_all_batches
from voltstream.gold.marts_builder import _conformed_latest_customers
from voltstream.ingestion.bronze_loader import ingest_batch_to_bronze
from voltstream.optimization.skew_lab import (
    SKEW_BENCHMARKS_TABLE,
    _standard_join_agg,
    build_salted_null_isolated_fleet_agg,
    run_skew_benchmark_suite,
)
from voltstream.optimization.storage_maintenance import (
    optimize_and_cluster_table,
    simulate_small_files_fragmentation,
)
from voltstream.silver.customers_cdc_scd2 import (
    SILVER_CUSTOMERS_SCD2,
    process_silver_customers_cdc,
)
from voltstream.silver.sessions_processor import SILVER_SESSIONS, process_silver_sessions


def _to_sorted_map(df) -> dict[str, tuple[int, float, float]]:
    return {
        row["customer_id"]: (
            int(row["lifetime_sessions"]),
            round(float(row["lifetime_kwh"]), 3),
            round(float(row["lifetime_spend"]), 2),
        )
        for row in df.collect()
    }


def test_skew_strategies_equivalence_and_partition_balance(
    spark: SparkSession,
    temp_config: VoltStreamConfig,
) -> None:
    generate_all_batches(temp_config.raw_landing_dir, seed=42, small_file_parts=4)
    ingest_batch_to_bronze(
        spark, temp_config, "batch_001", ingest_ts=datetime(2026, 11, 27, 12, 0, tzinfo=UTC)
    )
    ingest_batch_to_bronze(
        spark, temp_config, "batch_002", ingest_ts=datetime(2026, 11, 29, 12, 0, tzinfo=UTC)
    )
    process_silver_customers_cdc(spark, temp_config, batch_id="batch_001")
    process_silver_customers_cdc(spark, temp_config, batch_id="batch_002")
    process_silver_sessions(spark, temp_config, batch_id="batch_001")
    process_silver_sessions(spark, temp_config, batch_id="batch_002")

    sessions_df = read_delta(spark, temp_config, "silver", SILVER_SESSIONS)
    customers_df = _conformed_latest_customers(
        read_delta(spark, temp_config, "silver", SILVER_CUSTOMERS_SCD2)
    )

    results, salted_df = run_skew_benchmark_suite(
        spark=spark,
        cfg=temp_config,
        sessions_df=sessions_df,
        customers_df=customers_df,
        salt_factor=8,
        repartition_count=8,
        persist_metrics=True,
    )
    assert len(results) == 4
    by_strategy = {r.strategy: r for r in results}
    base = by_strategy["baseline_unsalted"]
    salted = by_strategy["pure_df_salting_x8_null_isolated"]

    # Pure-DF salting drastically reduces max-to-median partition skew ratio
    assert base.skew_ratio > salted.skew_ratio
    assert salted.max_partition_rows < base.max_partition_rows

    # All 4 strategies produce mathematically identical Gold per-customer metrics
    base_map = _to_sorted_map(_standard_join_agg(sessions_df, customers_df, broadcast_dim=False))
    bhj_map = _to_sorted_map(_standard_join_agg(sessions_df, customers_df, broadcast_dim=True))
    salted_map = _to_sorted_map(salted_df)
    salted_direct_map = _to_sorted_map(
        build_salted_null_isolated_fleet_agg(sessions_df, customers_df, salt_factor=8)
    )

    assert base_map == bhj_map == salted_map == salted_direct_map
    assert "GUEST_UNKNOWN" in salted_map

    # Telemetry persisted to Delta + local JSON report
    bench_table = read_delta(spark, temp_config, "metadata", SKEW_BENCHMARKS_TABLE)
    assert bench_table.count() == 4
    assert (temp_config.benchmark_output_dir / "skew_benchmarks.json").exists()


def test_small_files_fragmentation_and_delta_optimize_compaction(
    spark: SparkSession,
    temp_config: VoltStreamConfig,
) -> None:
    generate_all_batches(temp_config.raw_landing_dir, seed=42, small_file_parts=4)
    ingest_batch_to_bronze(
        spark, temp_config, "batch_001", ingest_ts=datetime(2026, 11, 27, 12, 0, tzinfo=UTC)
    )
    process_silver_sessions(spark, temp_config, batch_id="batch_001")

    frag_metrics = simulate_small_files_fragmentation(
        spark, temp_config, layer="silver", table_name=SILVER_SESSIONS, num_partitions=24
    )
    assert frag_metrics.num_files >= 16

    report = optimize_and_cluster_table(
        spark,
        temp_config,
        layer="silver",
        table_name=SILVER_SESSIONS,
        cluster_cols=("event_date", "station_id"),
        run_vacuum=True,
        vacuum_retention_hours=0,
    )
    assert report.pre_files == frag_metrics.num_files
    assert report.post_files < report.pre_files
    assert report.file_reduction_pct > 50.0
    assert report.vacuum_executed is True
    assert read_delta(spark, temp_config, "silver", SILVER_SESSIONS).filter(
        F.col("session_id").isNotNull()
    ).count() == 2000
