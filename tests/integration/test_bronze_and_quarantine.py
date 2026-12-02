"""Integration tests for Bronze ELT schema evolution and ANSI-safe Quarantine DLQ."""

from __future__ import annotations

from datetime import UTC, datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from voltstream.config import VoltStreamConfig
from voltstream.delta_io import read_delta, table_exists
from voltstream.generator.synthetic_chaos import generate_all_batches
from voltstream.ingestion.bronze_loader import ingest_batch_to_bronze
from voltstream.ingestion.quarantine import (
    QUARANTINE_TABLE,
    validate_and_quarantine_customers_cdc,
    validate_and_quarantine_sessions,
    validate_and_quarantine_stations,
)


def test_bronze_ingest_schema_evolution_and_ansi_quarantine(
    spark: SparkSession,
    temp_config: VoltStreamConfig,
) -> None:
    assert spark.conf.get("spark.sql.ansi.enabled") == "true"
    generate_all_batches(temp_config.raw_landing_dir, seed=42, small_file_parts=8)

    # Batch 1: clean baseline ELT
    b1_res = ingest_batch_to_bronze(
        spark,
        temp_config,
        "batch_001",
        ingest_ts=datetime(2026, 11, 27, 12, 0, 0, tzinfo=UTC),
    )
    b1_counts = {r.dataset: r.rows_ingested for r in b1_res}
    assert b1_counts == {"charging_sessions": 2000, "customers_cdc": 100, "stations_dim": 20}

    bronze_b1_sessions = read_delta(spark, temp_config, "bronze", "bronze_charging_sessions").filter(
        F.col("_batch_id") == "batch_001"
    )
    assert "_source_file" in bronze_b1_sessions.columns
    assert "_raw_payload_json" in bronze_b1_sessions.columns
    assert bronze_b1_sessions.filter(F.col("_source_file").isNull()).count() == 0

    b1_sess_val = validate_and_quarantine_sessions(spark, temp_config, bronze_b1_sessions)
    assert b1_sess_val.valid_rows == 2000
    assert b1_sess_val.quarantined_rows == 0
    assert not table_exists(spark, temp_config, "quarantine", QUARANTINE_TABLE)

    # Validate clean stations & customers CDC for Batch 1
    b1_stn_val = validate_and_quarantine_stations(
        spark, temp_config, read_delta(spark, temp_config, "bronze", "bronze_stations")
    )
    assert b1_stn_val.valid_rows == 20
    assert b1_stn_val.quarantined_rows == 0

    b1_cdc_val = validate_and_quarantine_customers_cdc(
        spark, temp_config, read_delta(spark, temp_config, "bronze", "bronze_customers_cdc")
    )
    assert b1_cdc_val.valid_rows == 100
    assert b1_cdc_val.quarantined_rows == 0

    # Batch 2: missing stations folder handled gracefully, sessions & CDC append
    b2_res = ingest_batch_to_bronze(
        spark,
        temp_config,
        "batch_002",
        ingest_ts=datetime(2026, 11, 29, 12, 0, 0, tzinfo=UTC),
    )
    b2_counts = {r.dataset: r.rows_ingested for r in b2_res}
    assert b2_counts == {"charging_sessions": 5000, "customers_cdc": 20, "stations_dim": 0}

    # Batch 3: schema drift (promo_code, grid_carbon_g_per_kwh) + 60 corrupt ANSI/domain rows
    b3_res = ingest_batch_to_bronze(
        spark,
        temp_config,
        "batch_003",
        ingest_ts=datetime(2026, 11, 30, 12, 0, 0, tzinfo=UTC),
    )
    b3_counts = {r.dataset: r.rows_ingested for r in b3_res}
    assert b3_counts == {"charging_sessions": 1500, "customers_cdc": 2, "stations_dim": 3}

    bronze_all_sessions = read_delta(spark, temp_config, "bronze", "bronze_charging_sessions")
    assert bronze_all_sessions.count() == 8500
    assert "promo_code" in bronze_all_sessions.columns
    assert "grid_carbon_g_per_kwh" in bronze_all_sessions.columns

    bronze_b3_sessions = bronze_all_sessions.filter(F.col("_batch_id") == "batch_003")
    b3_val = validate_and_quarantine_sessions(spark, temp_config, bronze_b3_sessions)
    assert b3_val.total_input_rows == 1500
    assert b3_val.valid_rows == 1440
    assert b3_val.quarantined_rows == 60
    assert b3_val.valid_df.count() == 1440

    q_df = read_delta(spark, temp_config, "quarantine", QUARANTINE_TABLE)
    assert q_df.count() == 60
    reasons_text = " | ".join(
        r["failure_reason"] for r in q_df.select("failure_reason").distinct().collect()
    )
    for expected_code in (
        "ANSI_CAST_ERROR:kwh_delivered",
        "ANSI_CAST_ERROR:total_amount",
        "ANSI_CAST_ERROR:event_ts",
        "INVALID_KWH",
        "NEGATIVE_AMOUNT",
        "MISSING_PK",
        "MISSING_STATION_ID",
    ):
        assert expected_code in reasons_text

    # Re-running quarantine on Batch 3 is idempotent (no duplicate DLQ records)
    validate_and_quarantine_sessions(spark, temp_config, bronze_b3_sessions)
    assert read_delta(spark, temp_config, "quarantine", QUARANTINE_TABLE).count() == 60
