"""ANSI-safe validation and Quarantine (Dead-Letter Queue) routing for Bronze feeds."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType

from voltstream.config import VoltStreamConfig
from voltstream.delta_io import get_delta_table, table_exists, write_delta

QUARANTINE_TABLE = "quarantine_records"


@dataclass(frozen=True)
class ValidationOutcome:
    """Validated DataFrame paired with Quarantine metrics (no .cache() used)."""

    valid_df: DataFrame
    source_table: str
    total_input_rows: int
    valid_rows: int
    quarantined_rows: int


def _persist_quarantine_records(
    spark: SparkSession,
    cfg: VoltStreamConfig,
    invalid_df: DataFrame,
    source_table: str,
    natural_key_col: str,
    quarantined_ts: datetime,
) -> int:
    """Write invalid rows idempotently into `quarantine_records` via Delta MERGE."""
    quarantine_df = (
        invalid_df.select(
            F.sha2(
                F.concat_ws(
                    "||",
                    F.lit(source_table),
                    F.col("_batch_id"),
                    F.coalesce(F.col(natural_key_col).cast(StringType()), F.lit("__NULL_KEY__")),
                    F.col("_raw_payload_json"),
                ),
                256,
            ).alias("quarantine_id"),
            F.lit(source_table).alias("source_table"),
            F.col("_batch_id").alias("batch_id"),
            F.col(natural_key_col).cast(StringType()).alias("natural_key"),
            F.col("_raw_payload_json").alias("raw_payload_json"),
            F.concat_ws(", ", F.col("_failure_reasons")).alias("failure_reason"),
            F.lit(quarantined_ts).cast("timestamp").alias("quarantined_ts"),
        )
        .dropDuplicates(["quarantine_id"])
    )

    deduped_q_count = quarantine_df.count()
    if deduped_q_count == 0:
        return 0

    if not table_exists(spark, cfg, "quarantine", QUARANTINE_TABLE):
        write_delta(
            quarantine_df,
            cfg,
            layer="quarantine",
            table_name=QUARANTINE_TABLE,
            mode="overwrite",
        )
    else:
        tgt = get_delta_table(spark, cfg, "quarantine", QUARANTINE_TABLE)
        (
            tgt.alias("tgt")
            .merge(quarantine_df.alias("src"), "tgt.quarantine_id = src.quarantine_id")
            .whenMatchedUpdate(
                set={
                    "failure_reason": "src.failure_reason",
                    "quarantined_ts": "src.quarantined_ts",
                }
            )
            .whenNotMatchedInsertAll()
            .execute()
        )
    return deduped_q_count


def _evaluate_validation(
    spark: SparkSession,
    cfg: VoltStreamConfig,
    annotated_df: DataFrame,
    source_table: str,
    natural_key_col: str,
    reasons: list[Column],
    output_columns: list[Column],
    quarantined_ts: datetime | None = None,
) -> ValidationOutcome:
    """Shared validation + Quarantine persistence engine across all Bronze feeds."""
    ts = quarantined_ts or datetime.now(UTC)
    with_reasons = annotated_df.withColumn(
        "_failure_reasons",
        F.filter(F.array(*reasons), lambda r: r.isNotNull()),
    )

    counts = with_reasons.agg(
        F.count(F.lit(1)).alias("total_rows"),
        F.coalesce(
            F.sum(F.when(F.size("_failure_reasons") == 0, 1).otherwise(0)),
            F.lit(0),
        ).alias("valid_rows"),
        F.coalesce(
            F.sum(F.when(F.size("_failure_reasons") > 0, 1).otherwise(0)),
            F.lit(0),
        ).alias("quarantined_rows"),
    ).collect()[0]

    total_rows = int(counts["total_rows"])
    valid_rows = int(counts["valid_rows"])
    quarantined_rows = int(counts["quarantined_rows"])

    if quarantined_rows > 0:
        invalid_df = with_reasons.filter(F.size("_failure_reasons") > 0)
        _persist_quarantine_records(
            spark=spark,
            cfg=cfg,
            invalid_df=invalid_df,
            source_table=source_table,
            natural_key_col=natural_key_col,
            quarantined_ts=ts,
        )

    valid_df = with_reasons.filter(F.size("_failure_reasons") == 0).select(*output_columns)
    return ValidationOutcome(
        valid_df=valid_df,
        source_table=source_table,
        total_input_rows=total_rows,
        valid_rows=valid_rows,
        quarantined_rows=quarantined_rows,
    )


def validate_and_quarantine_sessions(
    spark: SparkSession,
    cfg: VoltStreamConfig,
    bronze_sessions_df: DataFrame,
    quarantined_ts: datetime | None = None,
) -> ValidationOutcome:
    """Apply ANSI-safe try_cast and business rule validation on Bronze charging sessions."""
    df = bronze_sessions_df
    if "promo_code" not in df.columns:
        df = df.withColumn("promo_code", F.lit(None).cast(StringType()))
    if "grid_carbon_g_per_kwh" not in df.columns:
        df = df.withColumn("grid_carbon_g_per_kwh", F.lit(None).cast(StringType()))

    parsed = (
        df.withColumn("_kwh_parsed", F.expr("try_cast(kwh_delivered as decimal(12,3))"))
        .withColumn("_unit_price_parsed", F.expr("try_cast(unit_price as decimal(10,4))"))
        .withColumn("_total_amount_parsed", F.expr("try_cast(total_amount as decimal(12,2))"))
        .withColumn("_event_ts_parsed", F.expr("try_cast(event_ts as timestamp)"))
        .withColumn("_carbon_parsed", F.expr("try_cast(grid_carbon_g_per_kwh as double)"))
    )

    reasons: list[Column] = [
        F.when(
            F.col("session_id").isNull() | (F.trim(F.col("session_id")) == ""),
            F.lit("MISSING_PK"),
        ),
        F.when(
            F.col("station_id").isNull() | (F.trim(F.col("station_id")) == ""),
            F.lit("MISSING_STATION_ID"),
        ),
        F.when(
            F.col("kwh_delivered").isNull() | F.col("_kwh_parsed").isNull(),
            F.lit("ANSI_CAST_ERROR:kwh_delivered"),
        ),
        F.when(
            F.col("unit_price").isNull() | F.col("_unit_price_parsed").isNull(),
            F.lit("ANSI_CAST_ERROR:unit_price"),
        ),
        F.when(
            F.col("total_amount").isNull() | F.col("_total_amount_parsed").isNull(),
            F.lit("ANSI_CAST_ERROR:total_amount"),
        ),
        F.when(
            F.col("event_ts").isNull() | F.col("_event_ts_parsed").isNull(),
            F.lit("ANSI_CAST_ERROR:event_ts"),
        ),
        F.when(
            F.col("grid_carbon_g_per_kwh").isNotNull()
            & (F.trim(F.col("grid_carbon_g_per_kwh").cast(StringType())) != "")
            & F.col("_carbon_parsed").isNull(),
            F.lit("ANSI_CAST_ERROR:grid_carbon_g_per_kwh"),
        ),
        F.when(
            F.col("_kwh_parsed").isNotNull() & (F.col("_kwh_parsed") <= 0),
            F.lit("INVALID_KWH"),
        ),
        F.when(
            (F.col("_unit_price_parsed").isNotNull() & (F.col("_unit_price_parsed") < 0))
            | (F.col("_total_amount_parsed").isNotNull() & (F.col("_total_amount_parsed") < 0)),
            F.lit("NEGATIVE_AMOUNT"),
        ),
        F.when(
            F.col("charger_type").isNull() | ~F.col("charger_type").isin("DC_FAST", "LEVEL_2"),
            F.lit("INVALID_CHARGER_TYPE"),
        ),
    ]

    output_columns = [
        F.col("session_id").cast(StringType()).alias("session_id"),
        F.col("customer_id").cast(StringType()).alias("customer_id"),
        F.col("station_id").cast(StringType()).alias("station_id"),
        F.col("charger_type").cast(StringType()).alias("charger_type"),
        F.col("_kwh_parsed").alias("kwh_delivered"),
        F.col("_unit_price_parsed").alias("unit_price"),
        F.col("_total_amount_parsed").alias("total_amount"),
        F.coalesce(F.col("currency").cast(StringType()), F.lit("USD")).alias("currency"),
        F.col("_event_ts_parsed").alias("event_ts"),
        F.to_date(F.col("_event_ts_parsed")).alias("event_date"),
        F.col("promo_code").cast(StringType()).alias("promo_code"),
        F.col("_carbon_parsed").cast(DoubleType()).alias("grid_carbon_g_per_kwh"),
        F.col("_batch_id").alias("_batch_id"),
        F.col("_ingest_ts").alias("_ingest_ts"),
    ]

    return _evaluate_validation(
        spark=spark,
        cfg=cfg,
        annotated_df=parsed,
        source_table="bronze_charging_sessions",
        natural_key_col="session_id",
        reasons=reasons,
        output_columns=output_columns,
        quarantined_ts=quarantined_ts,
    )


def validate_and_quarantine_customers_cdc(
    spark: SparkSession,
    cfg: VoltStreamConfig,
    bronze_cdc_df: DataFrame,
    quarantined_ts: datetime | None = None,
) -> ValidationOutcome:
    """Validate Bronze customer CDC stream using ANSI-safe try_cast checks."""
    parsed = (
        bronze_cdc_df.withColumn("_op_seq_parsed", F.expr("try_cast(op_seq as bigint)"))
        .withColumn("_op_ts_parsed", F.expr("try_cast(op_ts as timestamp)"))
        .withColumn("_fleet_flag_parsed", F.expr("try_cast(fleet_flag as boolean)"))
    )

    reasons: list[Column] = [
        F.when(
            F.col("customer_id").isNull() | (F.trim(F.col("customer_id")) == ""),
            F.lit("MISSING_PK"),
        ),
        F.when(
            F.col("op_type").isNull() | ~F.col("op_type").isin("I", "U", "D"),
            F.lit("INVALID_OP_TYPE"),
        ),
        F.when(
            F.col("op_seq").isNull() | F.col("_op_seq_parsed").isNull(),
            F.lit("ANSI_CAST_ERROR:op_seq"),
        ),
        F.when(
            F.col("op_ts").isNull() | F.col("_op_ts_parsed").isNull(),
            F.lit("ANSI_CAST_ERROR:op_ts"),
        ),
        F.when(
            F.col("fleet_flag").isNull() | F.col("_fleet_flag_parsed").isNull(),
            F.lit("ANSI_CAST_ERROR:fleet_flag"),
        ),
    ]

    output_columns = [
        F.col("customer_id").cast(StringType()).alias("customer_id"),
        F.col("customer_name").cast(StringType()).alias("customer_name"),
        F.col("account_tier").cast(StringType()).alias("account_tier"),
        F.col("_fleet_flag_parsed").alias("fleet_flag"),
        F.col("region").cast(StringType()).alias("region"),
        F.col("op_type").cast(StringType()).alias("op_type"),
        F.col("_op_seq_parsed").alias("op_seq"),
        F.col("_op_ts_parsed").alias("op_ts"),
        F.col("_batch_id").alias("_batch_id"),
        F.col("_ingest_ts").alias("_ingest_ts"),
    ]

    return _evaluate_validation(
        spark=spark,
        cfg=cfg,
        annotated_df=parsed,
        source_table="bronze_customers_cdc",
        natural_key_col="customer_id",
        reasons=reasons,
        output_columns=output_columns,
        quarantined_ts=quarantined_ts,
    )


def validate_and_quarantine_stations(
    spark: SparkSession,
    cfg: VoltStreamConfig,
    bronze_stations_df: DataFrame,
    quarantined_ts: datetime | None = None,
) -> ValidationOutcome:
    """Validate Bronze stations feed using ANSI-safe try_cast checks."""
    parsed = bronze_stations_df.withColumn("_power_kw_parsed", F.expr("try_cast(power_kw as int)"))

    reasons: list[Column] = [
        F.when(
            F.col("station_id").isNull() | (F.trim(F.col("station_id")) == ""),
            F.lit("MISSING_PK"),
        ),
        F.when(
            F.col("power_kw").isNull() | F.col("_power_kw_parsed").isNull(),
            F.lit("ANSI_CAST_ERROR:power_kw"),
        ),
        F.when(
            F.col("_power_kw_parsed").isNotNull() & (F.col("_power_kw_parsed") <= 0),
            F.lit("INVALID_POWER_KW"),
        ),
    ]

    output_columns = [
        F.col("station_id").cast(StringType()).alias("station_id"),
        F.col("station_name").cast(StringType()).alias("station_name"),
        F.col("city").cast(StringType()).alias("city"),
        F.col("state").cast(StringType()).alias("state"),
        F.col("_power_kw_parsed").alias("power_kw"),
        F.col("operator_zone").cast(StringType()).alias("operator_zone"),
        F.col("_batch_id").alias("_batch_id"),
        F.col("_ingest_ts").alias("_ingest_ts"),
    ]

    return _evaluate_validation(
        spark=spark,
        cfg=cfg,
        annotated_df=parsed,
        source_table="bronze_stations",
        natural_key_col="station_id",
        reasons=reasons,
        output_columns=output_columns,
        quarantined_ts=quarantined_ts,
    )
