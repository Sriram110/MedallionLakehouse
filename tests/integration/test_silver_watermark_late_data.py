"""Integration tests for Silver sessions deduplication, watermarking, late arrivals & stations."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from voltstream.config import VoltStreamConfig
from voltstream.delta_io import read_delta
from voltstream.generator.synthetic_chaos import generate_all_batches
from voltstream.ingestion.bronze_loader import ingest_batch_to_bronze
from voltstream.silver.sessions_processor import (
    PIPELINE_NAME,
    SILVER_SESSIONS,
    process_silver_sessions,
)
from voltstream.silver.stations_processor import SILVER_STATIONS, process_silver_stations
from voltstream.silver.watermark_manager import get_watermark_with_lookback


def test_silver_sessions_watermark_late_data_dedup_and_idempotency(
    spark: SparkSession,
    temp_config: VoltStreamConfig,
) -> None:
    generate_all_batches(temp_config.raw_landing_dir, seed=42, small_file_parts=4)

    # Initial watermark before any runs
    wm0, safe0 = get_watermark_with_lookback(spark, temp_config, PIPELINE_NAME)
    assert wm0 is None
    assert safe0.year == 1970

    # Batch 1: 2,000 clean sessions + 20 stations
    b1_ingest = datetime(2026, 11, 27, 12, 0, 0, tzinfo=UTC)
    ingest_batch_to_bronze(spark, temp_config, "batch_001", ingest_ts=b1_ingest)

    stn_b1 = process_silver_stations(spark, temp_config, batch_id="batch_001")
    assert stn_b1.silver_total_rows == 20

    sess_b1 = process_silver_sessions(spark, temp_config, batch_id="batch_001")
    assert sess_b1.bronze_rows == 2000
    assert sess_b1.valid_rows == 2000
    assert sess_b1.deduped_rows == 0
    assert sess_b1.quarantined_rows == 0
    assert sess_b1.silver_total_rows == 2000

    wm1, safe1 = get_watermark_with_lookback(spark, temp_config, PIPELINE_NAME)
    assert wm1 == b1_ingest
    assert safe1 == b1_ingest - timedelta(hours=72)

    # Capture original kwh for SESS-B1-00001 before Batch 2 late-arriving correction
    b1_sess1_kwh = float(
        read_delta(spark, temp_config, "silver", SILVER_SESSIONS)
        .filter(F.col("session_id") == "SESS-B1-00001")
        .collect()[0]["kwh_delivered"]
    )

    # Batch 2: 5,000 raw = 150 intra-batch dupes + 20 late corrections to B1 + 180 new late + 4,650 new
    b2_ingest = datetime(2026, 11, 29, 12, 0, 0, tzinfo=UTC)
    ingest_batch_to_bronze(spark, temp_config, "batch_002", ingest_ts=b2_ingest)

    sess_b2 = process_silver_sessions(spark, temp_config, batch_id="batch_002")
    assert sess_b2.bronze_rows == 5000
    assert sess_b2.deduped_rows == 150
    assert sess_b2.valid_rows == 4850
    # 2,000 original + 4,650 B2 + 180 new late arrivals (20 SESS-B1-* were updates!) = 6,830
    assert sess_b2.silver_total_rows == 6830
    assert "2026-11-26" in sess_b2.impacted_event_dates

    # Verify late-arriving correction updated SESS-B1-00001 in Silver to exact Batch 2 payload
    b2_json = temp_config.raw_landing_dir / "batch_002" / "charging_sessions" / "part-000.json"
    expected_b2_kwh = next(
        float(rec["kwh_delivered"])
        for line in b2_json.read_text(encoding="utf-8").splitlines()
        if (rec := json.loads(line))["session_id"] == "SESS-B1-00001"
    )
    updated_row = (
        read_delta(spark, temp_config, "silver", SILVER_SESSIONS)
        .filter(F.col("session_id") == "SESS-B1-00001")
        .collect()[0]
    )
    updated_kwh = float(updated_row["kwh_delivered"])
    assert updated_kwh != b1_sess1_kwh
    assert round(updated_kwh, 3) == round(expected_b2_kwh, 3)
    assert updated_row["_batch_id"] == "batch_002"

    # Verify incremental watermark window mode & stale Batch 1 re-run idempotency
    # Re-running Batch 1 (older _ingest_ts) MUST NOT overwrite Batch 2's late correction!
    sess_b1_stale = process_silver_sessions(spark, temp_config, batch_id="batch_001")
    assert sess_b1_stale.silver_total_rows == 6830
    after_stale_kwh = float(
        read_delta(spark, temp_config, "silver", SILVER_SESSIONS)
        .filter(F.col("session_id") == "SESS-B1-00001")
        .collect()[0]["kwh_delivered"]
    )
    assert after_stale_kwh == updated_kwh

    # Watermark MUST NOT move backward after stale Batch 1 run
    wm_after_stale, _ = get_watermark_with_lookback(spark, temp_config, PIPELINE_NAME)
    assert wm_after_stale == b2_ingest

    # Batch 3: 1,440 valid sessions + 60 quarantined + 3 stations (2 new + 1 upgraded STN-005)
    b3_ingest = datetime(2026, 11, 30, 12, 0, 0, tzinfo=UTC)
    ingest_batch_to_bronze(spark, temp_config, "batch_003", ingest_ts=b3_ingest)

    stn_b3 = process_silver_stations(spark, temp_config, batch_id="batch_003")
    assert stn_b3.silver_total_rows == 22
    stn_5 = (
        read_delta(spark, temp_config, "silver", SILVER_STATIONS)
        .filter(F.col("station_id") == "STN-005")
        .collect()[0]
    )
    assert stn_5["power_kw"] == 350

    sess_b3 = process_silver_sessions(spark, temp_config, batch_id="batch_003")
    assert sess_b3.bronze_rows == 1500
    assert sess_b3.valid_rows == 1440
    assert sess_b3.quarantined_rows == 60
    assert sess_b3.silver_total_rows == 6830 + 1440  # 8,270 unique valid sessions total

    # Pure incremental watermark mode (batch_id=None) with 72h lookback is also 100% idempotent
    sess_inc = process_silver_sessions(spark, temp_config, batch_id=None)
    assert sess_inc.silver_total_rows == 8270
    wm_final, _ = get_watermark_with_lookback(spark, temp_config, PIPELINE_NAME)
    assert wm_final == b3_ingest
