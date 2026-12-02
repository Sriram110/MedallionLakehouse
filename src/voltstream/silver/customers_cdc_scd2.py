"""Silver SCD Type 2 CDC processor for customers (`silver_customers_scd2`).

Implements intra-batch CDC collapse (`op_seq DESC`), SHA-256 `row_hash` change
detection, idempotent `last_op_seq` guarding, and atomic Delta MERGE SCD Type 2
tracking (`effective_from`, `effective_to`, `is_current`, `is_deleted`).
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, TimestampType

from voltstream.config import VoltStreamConfig
from voltstream.delta_io import get_delta_table, read_delta, table_exists, write_delta
from voltstream.ingestion.quarantine import validate_and_quarantine_customers_cdc

BRONZE_CUSTOMERS_CDC = "bronze_customers_cdc"
SILVER_CUSTOMERS_SCD2 = "silver_customers_scd2"
STAGING_CDC_TABLE = "_stg_customers_cdc_merge"
HIGH_WATER_TIMESTAMP = "2999-12-31 23:59:59"


@dataclass(frozen=True)
class CustomersCDCResult:
    """Execution summary for `silver_customers_scd2` CDC merge."""

    batch_id: str | None
    bronze_rows: int
    collapsed_cdc_rows: int
    deduped_cdc_rows: int
    quarantined_rows: int
    applied_events: int
    silver_total_versions: int
    silver_active_customers: int


def _compute_row_hash(df: DataFrame) -> DataFrame:
    """Add deterministic SHA-256 attribute hash for SCD Type 2 change detection."""
    return df.withColumn(
        "row_hash",
        F.sha2(
            F.concat_ws(
                "||",
                F.coalesce(F.col("customer_name"), F.lit("")),
                F.coalesce(F.col("account_tier"), F.lit("")),
                F.coalesce(F.col("fleet_flag").cast("string"), F.lit("")),
                F.coalesce(F.col("region"), F.lit("")),
            ),
            256,
        ),
    )


def _format_scd2_target_columns(df: DataFrame) -> DataFrame:
    """Shape DataFrame into the canonical `silver_customers_scd2` schema."""
    return df.select(
        F.sha2(
            F.concat_ws("||", F.col("customer_id"), F.col("op_seq").cast("string")),
            256,
        ).alias("customer_sk"),
        F.col("customer_id"),
        F.col("customer_name"),
        F.col("account_tier"),
        F.col("fleet_flag"),
        F.col("region"),
        F.col("row_hash"),
        F.col("op_ts").alias("effective_from"),
        F.to_timestamp(F.lit(HIGH_WATER_TIMESTAMP)).cast(TimestampType()).alias("effective_to"),
        F.lit(True).cast(BooleanType()).alias("is_current"),
        F.lit(False).cast(BooleanType()).alias("is_deleted"),
        F.col("op_seq").alias("last_op_seq"),
    )


def process_silver_customers_cdc(
    spark: SparkSession,
    cfg: VoltStreamConfig,
    batch_id: str | None = None,
) -> CustomersCDCResult:
    """Process Bronze customer CDC events into `silver_customers_scd2`."""
    if not table_exists(spark, cfg, "bronze", BRONZE_CUSTOMERS_CDC):
        return CustomersCDCResult(batch_id, 0, 0, 0, 0, 0, 0, 0)

    bronze_df = read_delta(spark, cfg, "bronze", BRONZE_CUSTOMERS_CDC)
    if batch_id is not None:
        bronze_df = bronze_df.filter(F.col("_batch_id") == batch_id)

    bronze_rows = bronze_df.count()
    if bronze_rows == 0:
        if table_exists(spark, cfg, "silver", SILVER_CUSTOMERS_SCD2):
            cur = read_delta(spark, cfg, "silver", SILVER_CUSTOMERS_SCD2)
            return CustomersCDCResult(
                batch_id,
                0,
                0,
                0,
                0,
                0,
                cur.count(),
                cur.filter(F.col("is_current") & ~F.col("is_deleted")).count(),
            )
        return CustomersCDCResult(batch_id, 0, 0, 0, 0, 0, 0, 0)

    val = validate_and_quarantine_customers_cdc(spark, cfg, bronze_df)

    # Collapse multiple CDC operations within the same batch per customer_id
    cdc_window = Window.partitionBy("customer_id").orderBy(
        F.col("op_seq").desc(),
        F.col("op_ts").desc(),
        F.col("_ingest_ts").desc(),
    )
    collapsed = (
        val.valid_df.withColumn("_rn", F.row_number().over(cdc_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
    collapsed = _compute_row_hash(collapsed)
    collapsed_count = collapsed.count()
    deduped_cdc_rows = val.valid_rows - collapsed_count

    if not table_exists(spark, cfg, "silver", SILVER_CUSTOMERS_SCD2):
        initial_active = _format_scd2_target_columns(
            collapsed.filter(F.col("op_type") != "D")
        )
        applied_events = initial_active.count()
        write_delta(
            initial_active,
            cfg,
            layer="silver",
            table_name=SILVER_CUSTOMERS_SCD2,
            mode="overwrite",
        )
    else:
        existing_df = read_delta(spark, cfg, "silver", SILVER_CUSTOMERS_SCD2)
        latest_per_customer = existing_df.groupBy("customer_id").agg(
            F.max("last_op_seq").alias("tgt_max_op_seq")
        )
        current_active = existing_df.filter(F.col("is_current")).select(
            F.col("customer_id").alias("act_customer_id"),
            F.col("row_hash").alias("tgt_row_hash"),
        )

        # Idempotency guard: only consider CDC events strictly newer than last_op_seq
        fresh = (
            collapsed.alias("src")
            .join(latest_per_customer.alias("seq"), on="customer_id", how="left")
            .join(
                current_active.alias("act"),
                F.col("src.customer_id") == F.col("act.act_customer_id"),
                how="left",
            )
            .filter(F.col("src.op_seq") > F.coalesce(F.col("seq.tgt_max_op_seq"), F.lit(-1)))
        )

        # Classify changes to drive single atomic SCD2 Delta MERGE
        # 1) Expiring / deleting / no-op updating existing active rows (`merge_key = customer_id`)
        existing_updates = (
            fresh.filter(F.col("act.act_customer_id").isNotNull())
            .withColumn(
                "merge_key",
                F.col("customer_id"),
            )
            .withColumn(
                "_merge_action",
                F.when(F.col("op_type") == "D", F.lit("DELETE"))
                .when(F.col("row_hash") != F.col("act.tgt_row_hash"), F.lit("EXPIRE"))
                .otherwise(F.lit("NOOP_SEQ_BUMP")),
            )
            .withColumn("effective_ts", F.col("op_ts"))
            .select(
                "merge_key",
                "_merge_action",
                "customer_id",
                "customer_name",
                "account_tier",
                "fleet_flag",
                "region",
                "row_hash",
                "op_seq",
                "op_ts",
                "effective_ts",
            )
        )

        # 2) Inserting brand-new customers or new SCD2 versions (`merge_key = NULL` -> NOT MATCHED)
        new_versions = (
            fresh.filter(
                (F.col("op_type") != "D")
                & (
                    F.col("act.act_customer_id").isNull()
                    | (F.col("row_hash") != F.col("act.tgt_row_hash"))
                )
            )
            .withColumn("merge_key", F.lit(None).cast("string"))
            .withColumn("_merge_action", F.lit("INSERT"))
            .withColumn("effective_ts", F.col("op_ts"))
            .select(
                "merge_key",
                "_merge_action",
                "customer_id",
                "customer_name",
                "account_tier",
                "fleet_flag",
                "region",
                "row_hash",
                "op_seq",
                "op_ts",
                "effective_ts",
            )
        )

        staged = existing_updates.unionByName(new_versions)
        # Persist staging Delta table (Serverless-safe alternative to .cache()) before MERGE
        write_delta(
            staged,
            cfg,
            layer="metadata",
            table_name=STAGING_CDC_TABLE,
            mode="overwrite",
            overwrite_schema=True,
        )
        staged_persisted = read_delta(spark, cfg, "metadata", STAGING_CDC_TABLE)
        staged_row_count = staged_persisted.count()
        applied_events = (
            staged_persisted.select("customer_id").distinct().count()
            if staged_row_count > 0
            else 0
        )

        if staged_row_count > 0:
            tgt = get_delta_table(spark, cfg, "silver", SILVER_CUSTOMERS_SCD2)
            (
                tgt.alias("tgt")
                .merge(
                    staged_persisted.alias("src"),
                    "tgt.customer_id = src.merge_key AND tgt.is_current = true",
                )
                .whenMatchedUpdate(
                    condition="src._merge_action = 'DELETE'",
                    set={
                        "effective_to": "src.effective_ts",
                        "is_current": "false",
                        "is_deleted": "true",
                        "last_op_seq": "src.op_seq",
                    },
                )
                .whenMatchedUpdate(
                    condition="src._merge_action = 'EXPIRE'",
                    set={
                        "effective_to": "src.effective_ts",
                        "is_current": "false",
                        "last_op_seq": "src.op_seq",
                    },
                )
                .whenMatchedUpdate(
                    condition="src._merge_action = 'NOOP_SEQ_BUMP'",
                    set={
                        "last_op_seq": "src.op_seq",
                    },
                )
                .whenNotMatchedInsert(
                    condition="src._merge_action = 'INSERT'",
                    values={
                        "customer_sk": "sha2(concat_ws('||', src.customer_id, cast(src.op_seq as string)), 256)",
                        "customer_id": "src.customer_id",
                        "customer_name": "src.customer_name",
                        "account_tier": "src.account_tier",
                        "fleet_flag": "src.fleet_flag",
                        "region": "src.region",
                        "row_hash": "src.row_hash",
                        "effective_from": "src.op_ts",
                        "effective_to": f"to_timestamp('{HIGH_WATER_TIMESTAMP}')",
                        "is_current": "true",
                        "is_deleted": "false",
                        "last_op_seq": "src.op_seq",
                    },
                )
                .execute()
            )

    silver_df = read_delta(spark, cfg, "silver", SILVER_CUSTOMERS_SCD2)
    return CustomersCDCResult(
        batch_id=batch_id,
        bronze_rows=bronze_rows,
        collapsed_cdc_rows=collapsed_count,
        deduped_cdc_rows=deduped_cdc_rows,
        quarantined_rows=val.quarantined_rows,
        applied_events=applied_events,
        silver_total_versions=silver_df.count(),
        silver_active_customers=silver_df.filter(F.col("is_current") & ~F.col("is_deleted")).count(),
    )
