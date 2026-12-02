"""Stateful watermark & lookback window manager backed by `meta_watermarks` Delta table."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType, TimestampType

from voltstream.config import VoltStreamConfig
from voltstream.delta_io import get_delta_table, read_delta, table_exists, write_delta

WATERMARKS_TABLE = "meta_watermarks"
EPOCH_START = datetime(1970, 1, 1, tzinfo=UTC)

WATERMARK_SCHEMA = StructType(
    [
        StructField("pipeline_name", StringType(), False),
        StructField("watermark_ts", TimestampType(), False),
        StructField("lookback_hours", IntegerType(), False),
        StructField("last_batch_id", StringType(), False),
        StructField("updated_at", TimestampType(), False),
    ]
)


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def spark_ts_to_utc(dt: datetime) -> datetime:
    """Convert a PySpark-collected TimestampType (naive OS-local via fromtimestamp) to UTC."""
    if dt.tzinfo is None:
        # In Python 3, calling .astimezone(UTC) on a naive datetime interprets it in OS local TZ.
        return dt.astimezone(UTC)
    return dt.astimezone(UTC)


def get_watermark_with_lookback(
    spark: SparkSession,
    cfg: VoltStreamConfig,
    pipeline_name: str,
    lookback_hours: int | None = None,
) -> tuple[datetime | None, datetime]:
    """Return `(stored_watermark_ts, safe_window_start_ts)` for incremental processing.

    When no watermark exists yet, returns `(None, 1970-01-01T00:00:00Z)`.
    Otherwise subtracts `lookback_hours` (default `cfg.watermark_lookback_hours`, 72h)
    so late-arriving out-of-order events within the lookback window are captured cleanly.
    """
    eff_lookback = cfg.watermark_lookback_hours if lookback_hours is None else lookback_hours
    if not table_exists(spark, cfg, "metadata", WATERMARKS_TABLE):
        return None, EPOCH_START

    rows = (
        read_delta(spark, cfg, "metadata", WATERMARKS_TABLE)
        .filter(F.col("pipeline_name") == pipeline_name)
        .select("watermark_ts", "lookback_hours")
        .collect()
    )
    if not rows:
        return None, EPOCH_START

    wm_ts = spark_ts_to_utc(rows[0]["watermark_ts"])
    applied_lookback = eff_lookback if lookback_hours is not None else int(rows[0]["lookback_hours"])
    safe_start = wm_ts - timedelta(hours=applied_lookback)
    return wm_ts, safe_start


def commit_watermark(
    spark: SparkSession,
    cfg: VoltStreamConfig,
    pipeline_name: str,
    watermark_ts: datetime,
    last_batch_id: str,
    lookback_hours: int | None = None,
) -> datetime:
    """Persist or advance the high-watermark for `pipeline_name` monotonically."""
    eff_lookback = cfg.watermark_lookback_hours if lookback_hours is None else lookback_hours
    wm_utc = _ensure_utc(watermark_ts)
    now_utc = datetime.now(UTC)

    row_df = spark.range(1).select(
        F.lit(pipeline_name).cast(StringType()).alias("pipeline_name"),
        F.lit(wm_utc).cast(TimestampType()).alias("watermark_ts"),
        F.lit(int(eff_lookback)).cast(IntegerType()).alias("lookback_hours"),
        F.lit(last_batch_id).cast(StringType()).alias("last_batch_id"),
        F.lit(now_utc).cast(TimestampType()).alias("updated_at"),
    )

    if not table_exists(spark, cfg, "metadata", WATERMARKS_TABLE):
        write_delta(
            row_df,
            cfg,
            layer="metadata",
            table_name=WATERMARKS_TABLE,
            mode="overwrite",
        )
        return wm_utc

    tgt = get_delta_table(spark, cfg, "metadata", WATERMARKS_TABLE)
    (
        tgt.alias("tgt")
        .merge(row_df.alias("src"), "tgt.pipeline_name = src.pipeline_name")
        .whenMatchedUpdate(
            condition="src.watermark_ts >= tgt.watermark_ts",
            set={
                "watermark_ts": "src.watermark_ts",
                "lookback_hours": "src.lookback_hours",
                "last_batch_id": "src.last_batch_id",
                "updated_at": "src.updated_at",
            },
        )
        .whenNotMatchedInsertAll()
        .execute()
    )
    return wm_utc
