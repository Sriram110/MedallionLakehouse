"""Cross-layer reconciliation gate and Data Quality audit logger (`meta_dq_audit`)."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from voltstream.config import VoltStreamConfig
from voltstream.delta_io import read_delta, table_exists, write_delta
from voltstream.gold.marts_builder import (
    GOLD_DAILY_REVENUE,
    GOLD_FLEET_ANALYTICS,
    GOLD_STATION_SLA,
)
from voltstream.silver.sessions_processor import SILVER_SESSIONS, SessionsProcessResult

DQ_AUDIT_TABLE = "meta_dq_audit"

DQ_AUDIT_SCHEMA = StructType(
    [
        StructField("run_id", StringType(), False),
        StructField("batch_id", StringType(), False),
        StructField("table_name", StringType(), False),
        StructField("bronze_rows", LongType(), False),
        StructField("silver_valid_rows", LongType(), False),
        StructField("deduped_rows", LongType(), False),
        StructField("quarantined_rows", LongType(), False),
        StructField("reconciliation_passed", BooleanType(), False),
        StructField("details", StringType(), False),
        StructField("checked_at", TimestampType(), False),
    ]
)


class DataQualityGateError(RuntimeError):
    """Raised when Bronze->Silver conservation or Gold contract checks fail."""


@dataclass(frozen=True)
class ReconciliationReport:
    """Structured outcome of cross-layer row conservation and Gold contracts."""

    run_id: str
    batch_id: str
    bronze_rows: int
    silver_valid_rows: int
    deduped_rows: int
    quarantined_rows: int
    conservation_passed: bool
    gold_contracts_passed: bool
    passed: bool
    details: str


def _log_dq_audit(
    spark: SparkSession,
    cfg: VoltStreamConfig,
    record: tuple,
) -> None:
    (
        run_id,
        batch_id,
        table_name,
        bronze_rows,
        silver_valid_rows,
        deduped_rows,
        quarantined_rows,
        overall_ok,
        details,
        checked_at,
    ) = record
    audit_df = spark.range(1).select(
        F.lit(run_id).cast(StringType()).alias("run_id"),
        F.lit(batch_id).cast(StringType()).alias("batch_id"),
        F.lit(table_name).cast(StringType()).alias("table_name"),
        F.lit(bronze_rows).cast(LongType()).alias("bronze_rows"),
        F.lit(silver_valid_rows).cast(LongType()).alias("silver_valid_rows"),
        F.lit(deduped_rows).cast(LongType()).alias("deduped_rows"),
        F.lit(quarantined_rows).cast(LongType()).alias("quarantined_rows"),
        F.lit(overall_ok).cast(BooleanType()).alias("reconciliation_passed"),
        F.lit(details).cast(StringType()).alias("details"),
        F.lit(checked_at).cast(TimestampType()).alias("checked_at"),
    )
    write_delta(
        audit_df,
        cfg,
        layer="metadata",
        table_name=DQ_AUDIT_TABLE,
        mode="append",
    )


def verify_batch_reconciliation(
    spark: SparkSession,
    cfg: VoltStreamConfig,
    session_result: SessionsProcessResult,
    verify_gold_contracts: bool = True,
    raise_on_failure: bool = True,
) -> ReconciliationReport:
    """Assert Bronze == Silver Valid + Deduped + Quarantine and Gold invariants."""
    run_id = uuid.uuid4().hex[:12]
    batch_id = session_result.batch_id or "incremental_window"
    expected_sum = (
        session_result.valid_rows
        + session_result.deduped_rows
        + session_result.quarantined_rows
    )
    conservation_ok = session_result.bronze_rows == expected_sum

    detail_notes = [
        (
            f"conservation: bronze={session_result.bronze_rows} vs "
            f"valid({session_result.valid_rows})+dedup({session_result.deduped_rows})"
            f"+quarantine({session_result.quarantined_rows})={expected_sum}"
        )
    ]

    gold_ok = True
    if verify_gold_contracts and table_exists(spark, cfg, "silver", SILVER_SESSIONS):
        silver_stats = (
            read_delta(spark, cfg, "silver", SILVER_SESSIONS)
            .agg(
                F.count("session_id").alias("cnt"),
                F.coalesce(F.sum("kwh_delivered"), F.lit(0)).alias("kwh"),
            )
            .collect()[0]
        )
        silver_cnt = int(silver_stats["cnt"])
        silver_kwh = float(silver_stats["kwh"])

        for gold_table, cnt_col in (
            (GOLD_DAILY_REVENUE, "total_sessions"),
            (GOLD_FLEET_ANALYTICS, "lifetime_sessions"),
            (GOLD_STATION_SLA, "session_count"),
        ):
            if not table_exists(spark, cfg, "gold", gold_table):
                gold_ok = False
                detail_notes.append(f"{gold_table}: MISSING")
                continue
            g_df = read_delta(spark, cfg, "gold", gold_table)
            g_cnt = int(g_df.agg(F.coalesce(F.sum(cnt_col), F.lit(0))).collect()[0][0])
            if g_cnt != silver_cnt:
                gold_ok = False
                detail_notes.append(f"{gold_table}: sum({cnt_col})={g_cnt} != silver={silver_cnt}")
            else:
                detail_notes.append(f"{gold_table}: count_match={g_cnt}")

        if table_exists(spark, cfg, "gold", GOLD_DAILY_REVENUE):
            rev_df = read_delta(spark, cfg, "gold", GOLD_DAILY_REVENUE)
            bad_rev = rev_df.filter(
                F.col("event_date").isNull()
                | (F.col("total_sessions") <= 0)
                | (F.col("gross_revenue") < 0)
            ).count()
            g_kwh = float(rev_df.agg(F.coalesce(F.sum("total_kwh"), F.lit(0))).collect()[0][0])
            if bad_rev > 0 or abs(g_kwh - silver_kwh) > 0.05:
                gold_ok = False
                detail_notes.append(
                    f"gold_daily_revenue_kpis contract fail: bad_rows={bad_rev}, "
                    f"kwh={g_kwh:.3f} vs silver={silver_kwh:.3f}"
                )

    overall_ok = conservation_ok and gold_ok
    details = " | ".join(detail_notes)
    checked_at = datetime.now(UTC)

    _log_dq_audit(
        spark,
        cfg,
        (
            run_id,
            batch_id,
            "charging_sessions_medallion",
            int(session_result.bronze_rows),
            int(session_result.valid_rows),
            int(session_result.deduped_rows),
            int(session_result.quarantined_rows),
            bool(overall_ok),
            details,
            checked_at,
        ),
    )

    report = ReconciliationReport(
        run_id=run_id,
        batch_id=batch_id,
        bronze_rows=session_result.bronze_rows,
        silver_valid_rows=session_result.valid_rows,
        deduped_rows=session_result.deduped_rows,
        quarantined_rows=session_result.quarantined_rows,
        conservation_passed=conservation_ok,
        gold_contracts_passed=gold_ok,
        passed=overall_ok,
        details=details,
    )
    if raise_on_failure and not overall_ok:
        raise DataQualityGateError(f"Reconciliation gate FAILED for {batch_id}: {details}")
    return report
