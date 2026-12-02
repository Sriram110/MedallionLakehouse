"""Integration tests for Gold analytical marts, late-arrival recompute, and DQ Reconciliation Gate."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from voltstream.config import VoltStreamConfig
from voltstream.delta_io import read_delta
from voltstream.generator.synthetic_chaos import generate_all_batches
from voltstream.gold.marts_builder import (
    GOLD_DAILY_REVENUE,
    GOLD_FLEET_ANALYTICS,
    GOLD_STATION_SLA,
    build_all_gold_marts,
)
from voltstream.ingestion.bronze_loader import ingest_batch_to_bronze
from voltstream.quality.reconciliation import (
    DQ_AUDIT_TABLE,
    DataQualityGateError,
    verify_batch_reconciliation,
)
from voltstream.silver.customers_cdc_scd2 import process_silver_customers_cdc
from voltstream.silver.sessions_processor import (
    SessionsProcessResult,
    process_silver_sessions,
)
from voltstream.silver.stations_processor import process_silver_stations


def test_gold_marts_incremental_late_recompute_and_reconciliation_gate(
    spark: SparkSession,
    temp_config: VoltStreamConfig,
) -> None:
    generate_all_batches(temp_config.raw_landing_dir, seed=42, small_file_parts=4)

    # Batch 1 end-to-end
    ingest_batch_to_bronze(
        spark, temp_config, "batch_001", ingest_ts=datetime(2026, 11, 27, 12, 0, tzinfo=UTC)
    )
    process_silver_stations(spark, temp_config, batch_id="batch_001")
    process_silver_customers_cdc(spark, temp_config, batch_id="batch_001")
    s1 = process_silver_sessions(spark, temp_config, batch_id="batch_001")

    g1 = build_all_gold_marts(spark, temp_config)
    assert g1.daily_revenue_rows > 0
    assert g1.fleet_analytics_rows == 100
    assert g1.station_sla_rows > 0

    r1 = verify_batch_reconciliation(spark, temp_config, s1)
    assert r1.passed is True
    assert r1.conservation_passed is True
    assert r1.gold_contracts_passed is True

    nov26_before = int(
        read_delta(spark, temp_config, "gold", GOLD_DAILY_REVENUE)
        .filter(F.col("event_date") == F.lit("2026-11-26"))
        .agg(F.sum("total_sessions"))
        .collect()[0][0]
    )

    # Batch 2: late arrivals land on 2026-11-26 -> incremental impacted_dates recompute
    ingest_batch_to_bronze(
        spark, temp_config, "batch_002", ingest_ts=datetime(2026, 11, 29, 12, 0, tzinfo=UTC)
    )
    process_silver_customers_cdc(spark, temp_config, batch_id="batch_002")
    s2 = process_silver_sessions(spark, temp_config, batch_id="batch_002")
    assert "2026-11-26" in s2.impacted_event_dates

    build_all_gold_marts(spark, temp_config, impacted_dates=s2.impacted_event_dates)
    r2 = verify_batch_reconciliation(spark, temp_config, s2)
    assert r2.passed is True

    nov26_after = int(
        read_delta(spark, temp_config, "gold", GOLD_DAILY_REVENUE)
        .filter(F.col("event_date") == F.lit("2026-11-26"))
        .agg(F.sum("total_sessions"))
        .collect()[0][0]
    )
    assert nov26_after >= nov26_before + 180
    assert (
        int(
            read_delta(spark, temp_config, "gold", GOLD_DAILY_REVENUE)
            .agg(F.sum("total_sessions"))
            .collect()[0][0]
        )
        == 6830
    )

    # Batch 3: schema drift + 60 quarantined + 3 stations
    ingest_batch_to_bronze(
        spark, temp_config, "batch_003", ingest_ts=datetime(2026, 11, 30, 12, 0, tzinfo=UTC)
    )
    process_silver_stations(spark, temp_config, batch_id="batch_003")
    process_silver_customers_cdc(spark, temp_config, batch_id="batch_003")
    s3 = process_silver_sessions(spark, temp_config, batch_id="batch_003")

    build_all_gold_marts(spark, temp_config, impacted_dates=s3.impacted_event_dates)
    r3 = verify_batch_reconciliation(spark, temp_config, s3)
    assert r3.passed is True
    assert r3.bronze_rows == 1500
    assert r3.silver_valid_rows == 1440
    assert r3.quarantined_rows == 60

    # Carbon metric populated from Batch 3 drifted column `grid_carbon_g_per_kwh`
    total_carbon = float(
        read_delta(spark, temp_config, "gold", GOLD_STATION_SLA)
        .agg(F.sum("estimated_carbon_g"))
        .collect()[0][0]
    )
    assert total_carbon > 0.0

    # Verify GUEST_UNKNOWN bucket in fleet analytics
    guest_row = (
        read_delta(spark, temp_config, "gold", GOLD_FLEET_ANALYTICS)
        .filter(F.col("customer_id") == "GUEST_UNKNOWN")
        .collect()
    )
    assert len(guest_row) == 1
    assert guest_row[0]["lifetime_sessions"] > 0

    # Verify audit log captured all 3 batches
    assert read_delta(spark, temp_config, "metadata", DQ_AUDIT_TABLE).count() == 3

    # Verify reconciliation gate blocks tampered/mismatched counts
    bad_result = SessionsProcessResult(
        batch_id="tampered_batch",
        bronze_rows=100,
        valid_rows=90,
        deduped_rows=0,
        quarantined_rows=0,
        silver_total_rows=8270,
    )
    with pytest.raises(DataQualityGateError):
        verify_batch_reconciliation(spark, temp_config, bad_result, raise_on_failure=True)
