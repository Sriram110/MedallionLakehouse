"""Silver dimension processor for charging stations (`silver_stations`)."""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from voltstream.config import VoltStreamConfig
from voltstream.delta_io import get_delta_table, read_delta, table_exists, write_delta
from voltstream.ingestion.quarantine import validate_and_quarantine_stations

BRONZE_STATIONS = "bronze_stations"
SILVER_STATIONS = "silver_stations"


@dataclass(frozen=True)
class StationsProcessResult:
    """Execution summary for `silver_stations` upsert."""

    batch_id: str | None
    bronze_rows: int
    valid_rows: int
    deduped_rows: int
    quarantined_rows: int
    silver_total_rows: int


def process_silver_stations(
    spark: SparkSession,
    cfg: VoltStreamConfig,
    batch_id: str | None = None,
) -> StationsProcessResult:
    """Validate, deduplicate, and idempotently MERGE `bronze_stations` into `silver_stations`."""
    if not table_exists(spark, cfg, "bronze", BRONZE_STATIONS):
        return StationsProcessResult(batch_id, 0, 0, 0, 0, 0)

    bronze_df = read_delta(spark, cfg, "bronze", BRONZE_STATIONS)
    if batch_id is not None:
        bronze_df = bronze_df.filter(F.col("_batch_id") == batch_id)

    bronze_rows = bronze_df.count()
    if bronze_rows == 0:
        silver_cnt = (
            read_delta(spark, cfg, "silver", SILVER_STATIONS).count()
            if table_exists(spark, cfg, "silver", SILVER_STATIONS)
            else 0
        )
        return StationsProcessResult(batch_id, 0, 0, 0, 0, silver_cnt)

    val = validate_and_quarantine_stations(spark, cfg, bronze_df)
    w = Window.partitionBy("station_id").orderBy(F.col("_ingest_ts").desc(), F.col("power_kw").desc())
    deduped = (
        val.valid_df.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .withColumnRenamed("_ingest_ts", "_updated_ts")
    )

    deduped_valid_rows = deduped.count()
    deduped_rows = val.valid_rows - deduped_valid_rows

    if not table_exists(spark, cfg, "silver", SILVER_STATIONS):
        write_delta(
            deduped,
            cfg,
            layer="silver",
            table_name=SILVER_STATIONS,
            mode="overwrite",
        )
    else:
        tgt = get_delta_table(spark, cfg, "silver", SILVER_STATIONS)
        (
            tgt.alias("tgt")
            .merge(deduped.alias("src"), "tgt.station_id = src.station_id")
            .whenMatchedUpdate(
                condition="src._updated_ts >= tgt._updated_ts",
                set={
                    "station_name": "src.station_name",
                    "city": "src.city",
                    "state": "src.state",
                    "power_kw": "src.power_kw",
                    "operator_zone": "src.operator_zone",
                    "_batch_id": "src._batch_id",
                    "_updated_ts": "src._updated_ts",
                },
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

    silver_total = read_delta(spark, cfg, "silver", SILVER_STATIONS).count()
    return StationsProcessResult(
        batch_id=batch_id,
        bronze_rows=bronze_rows,
        valid_rows=deduped_valid_rows,
        deduped_rows=deduped_rows,
        quarantined_rows=val.quarantined_rows,
        silver_total_rows=silver_total,
    )
