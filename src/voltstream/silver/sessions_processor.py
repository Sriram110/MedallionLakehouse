"""Silver fact processor for charging sessions (`silver_charging_sessions`).

Handles stateful watermarking with lookback windows, intra-batch deduplication
via ROW_NUMBER(), late-arriving event updates, and idempotent Delta MERGE INTO.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from voltstream.config import VoltStreamConfig
from voltstream.delta_io import get_delta_table, read_delta, table_exists, write_delta
from voltstream.ingestion.quarantine import validate_and_quarantine_sessions
from voltstream.silver.watermark_manager import (
    commit_watermark,
    get_watermark_with_lookback,
    spark_ts_to_utc,
)

BRONZE_SESSIONS = "bronze_charging_sessions"
SILVER_SESSIONS = "silver_charging_sessions"
PIPELINE_NAME = "silver_charging_sessions"


@dataclass(frozen=True)
class SessionsProcessResult:
    """Execution summary and reconciliation counts for `silver_charging_sessions`."""

    batch_id: str | None
    bronze_rows: int
    valid_rows: int
    deduped_rows: int
    quarantined_rows: int
    silver_total_rows: int
    impacted_event_dates: list[str] = field(default_factory=list)
    committed_watermark_ts: str | None = None


def process_silver_sessions(
    spark: SparkSession,
    cfg: VoltStreamConfig,
    batch_id: str | None = None,
    lookback_hours: int | None = None,
    advance_watermark: bool = True,
) -> SessionsProcessResult:
    """Process Bronze charging sessions into conformed `silver_charging_sessions`."""
    if not table_exists(spark, cfg, "bronze", BRONZE_SESSIONS):
        return SessionsProcessResult(batch_id, 0, 0, 0, 0, 0)

    bronze_df = read_delta(spark, cfg, "bronze", BRONZE_SESSIONS)
    if batch_id is not None:
        candidate_df = bronze_df.filter(F.col("_batch_id") == batch_id)
    else:
        _, safe_wm_start = get_watermark_with_lookback(
            spark, cfg, PIPELINE_NAME, lookback_hours=lookback_hours
        )
        candidate_df = bronze_df.filter(
            (F.col("_ingest_ts") >= F.lit(safe_wm_start).cast("timestamp"))
            | (F.expr("try_cast(event_ts as timestamp)") >= F.lit(safe_wm_start).cast("timestamp"))
        )

    bronze_rows = candidate_df.count()
    if bronze_rows == 0:
        silver_cnt = (
            read_delta(spark, cfg, "silver", SILVER_SESSIONS).count()
            if table_exists(spark, cfg, "silver", SILVER_SESSIONS)
            else 0
        )
        return SessionsProcessResult(batch_id, 0, 0, 0, 0, silver_cnt)

    val = validate_and_quarantine_sessions(spark, cfg, candidate_df)

    # Intra-batch deduplication: deterministic tie-breaker ensures repeatable winner
    dedup_window = Window.partitionBy("session_id").orderBy(
        F.col("_ingest_ts").desc(),
        F.col("event_ts").desc(),
        F.col("kwh_delivered").desc(),
        F.col("total_amount").desc(),
    )
    deduped_df = (
        val.valid_df.withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .withColumnRenamed("_ingest_ts", "_updated_ts")
    )

    valid_deduped_count = deduped_df.count()
    deduped_rows = val.valid_rows - valid_deduped_count

    incoming_dates = {
        str(row["event_date"])
        for row in deduped_df.select("event_date").distinct().collect()
        if row["event_date"] is not None
    }
    prior_dates: set[str] = set()
    if valid_deduped_count > 0 and table_exists(spark, cfg, "silver", SILVER_SESSIONS):
        # Capture prior event_dates of matched keys in case late corrections shift a session's date.
        existing_silver = read_delta(spark, cfg, "silver", SILVER_SESSIONS)
        prior_dates = {
            str(row["event_date"])
            for row in (
                existing_silver.alias("tgt")
                .join(deduped_df.select("session_id").alias("src"), on="session_id", how="inner")
                .select("tgt.event_date")
                .distinct()
                .collect()
            )
            if row["event_date"] is not None
        }
    impacted_dates = sorted(incoming_dates | prior_dates)

    if valid_deduped_count > 0:
        if not table_exists(spark, cfg, "silver", SILVER_SESSIONS):
            write_delta(
                deduped_df,
                cfg,
                layer="silver",
                table_name=SILVER_SESSIONS,
                mode="overwrite",
                cluster_by=("event_date", "station_id"),
            )
        else:
            tgt = get_delta_table(spark, cfg, "silver", SILVER_SESSIONS)
            (
                tgt.alias("tgt")
                .merge(deduped_df.alias("src"), "tgt.session_id = src.session_id")
                .whenMatchedUpdate(
                    condition="src._updated_ts >= tgt._updated_ts",
                    set={
                        "customer_id": "src.customer_id",
                        "station_id": "src.station_id",
                        "charger_type": "src.charger_type",
                        "kwh_delivered": "src.kwh_delivered",
                        "unit_price": "src.unit_price",
                        "total_amount": "src.total_amount",
                        "currency": "src.currency",
                        "event_ts": "src.event_ts",
                        "event_date": "src.event_date",
                        "promo_code": "src.promo_code",
                        "grid_carbon_g_per_kwh": "src.grid_carbon_g_per_kwh",
                        "_batch_id": "src._batch_id",
                        "_updated_ts": "src._updated_ts",
                    },
                )
                .whenNotMatchedInsertAll()
                .execute()
            )

    committed_wm: str | None = None
    if advance_watermark:
        max_ingest_row = candidate_df.agg(F.max("_ingest_ts").alias("max_ts")).collect()[0]
        max_ts = max_ingest_row["max_ts"]
        if max_ts is not None:
            effective_batch = batch_id or "incremental_window"
            wm_dt = commit_watermark(
                spark=spark,
                cfg=cfg,
                pipeline_name=PIPELINE_NAME,
                watermark_ts=spark_ts_to_utc(max_ts),
                last_batch_id=effective_batch,
                lookback_hours=lookback_hours,
            )
            committed_wm = wm_dt.isoformat()

    silver_total = (
        read_delta(spark, cfg, "silver", SILVER_SESSIONS).count()
        if table_exists(spark, cfg, "silver", SILVER_SESSIONS)
        else 0
    )
    return SessionsProcessResult(
        batch_id=batch_id,
        bronze_rows=bronze_rows,
        valid_rows=valid_deduped_count,
        deduped_rows=deduped_rows,
        quarantined_rows=val.quarantined_rows,
        silver_total_rows=silver_total,
        impacted_event_dates=impacted_dates,
        committed_watermark_ts=committed_wm,
    )
