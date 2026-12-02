"""Integration tests for Silver CDC collapse, SCD Type 2 versioning, soft deletes & idempotency."""

from __future__ import annotations

from datetime import UTC, datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from voltstream.config import VoltStreamConfig
from voltstream.delta_io import read_delta
from voltstream.generator.synthetic_chaos import generate_all_batches
from voltstream.ingestion.bronze_loader import ingest_batch_to_bronze
from voltstream.silver.customers_cdc_scd2 import (
    SILVER_CUSTOMERS_SCD2,
    process_silver_customers_cdc,
)


def test_silver_cdc_scd2_lifecycle_and_idempotency(
    spark: SparkSession,
    temp_config: VoltStreamConfig,
) -> None:
    generate_all_batches(temp_config.raw_landing_dir, seed=42, small_file_parts=4)

    # Batch 1: 100 initial customers
    ingest_batch_to_bronze(
        spark,
        temp_config,
        "batch_001",
        ingest_ts=datetime(2026, 11, 27, 12, 0, 0, tzinfo=UTC),
    )
    res_b1 = process_silver_customers_cdc(spark, temp_config, batch_id="batch_001")
    assert res_b1.bronze_rows == 100
    assert res_b1.silver_total_versions == 100
    assert res_b1.silver_active_customers == 100

    # Batch 2: 10 new I, 2 multi-op U (CUST-011/012), 3 single U (015-017), 2 D (020-021), 1 no-op (030)
    ingest_batch_to_bronze(
        spark,
        temp_config,
        "batch_002",
        ingest_ts=datetime(2026, 11, 29, 12, 0, 0, tzinfo=UTC),
    )
    res_b2 = process_silver_customers_cdc(spark, temp_config, batch_id="batch_002")
    assert res_b2.bronze_rows == 20
    assert res_b2.collapsed_cdc_rows == 18
    assert res_b2.deduped_cdc_rows == 2
    assert res_b2.silver_total_versions == 115  # 100 initial + 10 new + 5 changed U versions
    assert res_b2.silver_active_customers == 108  # 100 + 10 - 2 soft-deleted

    scd2 = read_delta(spark, temp_config, "silver", SILVER_CUSTOMERS_SCD2)

    # Verify version chaining on multi-op CUST-011 (collapsed to ENTERPRISE_FLEET)
    c11 = scd2.filter(F.col("customer_id") == "CUST-011").orderBy("effective_from").collect()
    assert len(c11) == 2
    assert c11[0]["is_current"] is False
    assert c11[1]["is_current"] is True
    assert c11[1]["account_tier"] == "ENTERPRISE_FLEET"
    assert c11[1]["fleet_flag"] is True
    assert c11[0]["effective_to"] == c11[1]["effective_from"]

    # Verify soft delete on CUST-020
    c20 = scd2.filter(F.col("customer_id") == "CUST-020").collect()
    assert len(c20) == 1
    assert c20[0]["is_current"] is False
    assert c20[0]["is_deleted"] is True

    # Verify no-op update on CUST-030 did NOT create a duplicate version
    c30 = scd2.filter(F.col("customer_id") == "CUST-030").collect()
    assert len(c30) == 1
    assert c30[0]["is_current"] is True
    assert c30[0]["last_op_seq"] > 100

    # Re-running Batch 2 MUST be 100% idempotent
    res_b2_rerun = process_silver_customers_cdc(spark, temp_config, batch_id="batch_002")
    assert res_b2_rerun.applied_events == 0
    assert res_b2_rerun.silver_total_versions == 115
    assert res_b2_rerun.silver_active_customers == 108

    # Batch 3: 1 update (CUST-025) + 1 insert (CUST-111)
    ingest_batch_to_bronze(
        spark,
        temp_config,
        "batch_003",
        ingest_ts=datetime(2026, 11, 30, 12, 0, 0, tzinfo=UTC),
    )
    res_b3 = process_silver_customers_cdc(spark, temp_config, batch_id="batch_003")
    assert res_b3.silver_total_versions == 117
    assert res_b3.silver_active_customers == 109
