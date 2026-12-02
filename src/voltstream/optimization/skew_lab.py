"""Serverless-safe Data Skew profiler and mitigation benchmark lab.

Zero `.rdd`, zero `.cache()`, zero `.persist()` — works identically on Local Delta
and Databricks Free Edition Serverless Spark Connect.
"""

from __future__ import annotations

import json
import logging
import time
import uuid
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from functools import reduce

from py4j.protocol import Py4JJavaError
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DecimalType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    TimestampType,
)
from pyspark.sql.utils import AnalysisException

from voltstream.config import VoltStreamConfig
from voltstream.delta_io import write_delta

logger = logging.getLogger(__name__)
SKEW_BENCHMARKS_TABLE = "meta_skew_benchmarks"


@dataclass(frozen=True)
class PartitionSkewProfile:
    """Partition balance telemetry computed via `spark_partition_id()`."""

    num_partitions: int
    total_rows: int
    min_partition_rows: int
    median_partition_rows: float
    p95_partition_rows: float
    max_partition_rows: int
    skew_ratio: float


@dataclass(frozen=True)
class SkewBenchmarkResult:
    """Benchmark telemetry for one skew mitigation strategy."""

    run_id: str
    scenario: str
    strategy: str
    input_rows: int
    num_partitions: int
    max_partition_rows: int
    median_partition_rows: float
    p95_partition_rows: float
    skew_ratio: float
    duration_ms: int
    output_rows: int
    created_at: datetime


def measure_partition_skew(df: DataFrame) -> PartitionSkewProfile:
    """Measure per-partition row distribution using `F.spark_partition_id()` (zero `.rdd`)."""
    stats_row = (
        df.groupBy(F.spark_partition_id().alias("pid"))
        .agg(F.count(F.lit(1)).alias("cnt"))
        .agg(
            F.count(F.lit(1)).alias("num_partitions"),
            F.coalesce(F.sum("cnt"), F.lit(0)).alias("total_rows"),
            F.coalesce(F.min("cnt"), F.lit(0)).alias("min_rows"),
            F.coalesce(F.expr("percentile_approx(cnt, 0.5)"), F.lit(0.0)).alias("median_rows"),
            F.coalesce(F.expr("percentile_approx(cnt, 0.95)"), F.lit(0.0)).alias("p95_rows"),
            F.coalesce(F.max("cnt"), F.lit(0)).alias("max_rows"),
        )
        .collect()[0]
    )
    median_val = float(stats_row["median_rows"])
    max_val = int(stats_row["max_rows"])
    skew_ratio = round(max_val / max(median_val, 1.0), 3)
    return PartitionSkewProfile(
        num_partitions=int(stats_row["num_partitions"]),
        total_rows=int(stats_row["total_rows"]),
        min_partition_rows=int(stats_row["min_rows"]),
        median_partition_rows=round(median_val, 2),
        p95_partition_rows=round(float(stats_row["p95_rows"]), 2),
        max_partition_rows=max_val,
        skew_ratio=skew_ratio,
    )


def _safe_set_conf(spark: SparkSession, key: str, value: str) -> str | None:
    """Set a Spark runtime conf safely, returning prior value (no-op if locked on Serverless)."""
    try:
        prev = spark.conf.get(key)
        spark.conf.set(key, value)
        return prev
    except (AnalysisException, Py4JJavaError, ValueError) as exc:
        logger.debug("Skipping Spark conf %s=%s: %s", key, value, exc)
        return None


def _finalize_fleet_metrics(df: DataFrame) -> DataFrame:
    """Normalize schema and fill unregistered/guest customer metadata cleanly."""
    return df.select(
        F.coalesce(F.col("customer_id"), F.lit("GUEST_UNKNOWN")).cast(StringType()).alias("customer_id"),
        F.coalesce(F.col("customer_name"), F.lit("Guest Driver (Unregistered)"))
        .cast(StringType())
        .alias("customer_name"),
        F.coalesce(F.col("account_tier"), F.lit("GUEST")).cast(StringType()).alias("account_tier"),
        F.coalesce(F.col("fleet_flag"), F.lit(False)).cast(BooleanType()).alias("fleet_flag"),
        F.col("lifetime_sessions").cast(LongType()).alias("lifetime_sessions"),
        F.col("lifetime_kwh").cast(DecimalType(18, 3)).alias("lifetime_kwh"),
        F.col("lifetime_spend").cast(DecimalType(18, 2)).alias("lifetime_spend"),
        F.col("last_session_ts").cast(TimestampType()).alias("last_session_ts"),
    )


def _standard_join_agg(
    sessions_df: DataFrame,
    customers_df: DataFrame,
    broadcast_dim: bool = False,
) -> DataFrame:
    """Shared standard join + aggregate path for Baseline, Broadcast, and AQE strategies."""
    dim = customers_df.select("customer_id", "customer_name", "account_tier", "fleet_flag")
    dim_join = F.broadcast(dim) if broadcast_dim else dim

    joined = sessions_df.join(dim_join, on="customer_id", how="left")
    grouped = joined.groupBy(
        F.coalesce(F.col("customer_id"), F.lit("GUEST_UNKNOWN")).alias("customer_id"),
        F.coalesce(F.col("customer_name"), F.lit("Guest Driver (Unregistered)")).alias("customer_name"),
        F.coalesce(F.col("account_tier"), F.lit("GUEST")).alias("account_tier"),
        F.coalesce(F.col("fleet_flag"), F.lit(False)).alias("fleet_flag"),
    ).agg(
        F.count("session_id").alias("lifetime_sessions"),
        F.sum("kwh_delivered").alias("lifetime_kwh"),
        F.sum("total_amount").alias("lifetime_spend"),
        F.max("event_ts").alias("last_session_ts"),
    )
    return _finalize_fleet_metrics(grouped)


def build_salted_null_isolated_fleet_agg(
    sessions_df: DataFrame,
    customers_df: DataFrame,
    salt_factor: int = 8,
    seed: int = 42,
) -> DataFrame:
    """Compute fleet customer metrics using Pure-DF Key Salting + NULL-Key Isolation.

    1) Isolates `customer_id IS NULL` guest sessions and performs a two-stage salted
       aggregation directly without shuffling NULL keys through a join.
    2) Salts non-null `customer_id` keys across `0..salt_factor-1`, explodes the
       customer dimension across the same salt range, executes a balanced join,
       and performs two-stage partial->final aggregation.
    """
    dim = customers_df.select("customer_id", "customer_name", "account_tier", "fleet_flag")

    # Branch A: NULL-Key Isolation (guest sessions never enter the customer join)
    null_sessions = sessions_df.filter(F.col("customer_id").isNull())
    null_stage1 = (
        null_sessions.withColumn("_salt", F.floor(F.rand(seed) * salt_factor).cast("int"))
        .groupBy("_salt")
        .agg(
            F.count("session_id").alias("_p_cnt"),
            F.sum("kwh_delivered").alias("_p_kwh"),
            F.sum("total_amount").alias("_p_spend"),
            F.max("event_ts").alias("_p_ts"),
        )
    )
    null_final = null_stage1.agg(
        F.coalesce(F.sum("_p_cnt"), F.lit(0)).cast(LongType()).alias("lifetime_sessions"),
        F.sum("_p_kwh").alias("lifetime_kwh"),
        F.sum("_p_spend").alias("lifetime_spend"),
        F.max("_p_ts").alias("last_session_ts"),
    ).filter(F.col("lifetime_sessions") > 0).select(
        F.lit("GUEST_UNKNOWN").alias("customer_id"),
        F.lit("Guest Driver (Unregistered)").alias("customer_name"),
        F.lit("GUEST").alias("account_tier"),
        F.lit(False).alias("fleet_flag"),
        "lifetime_sessions",
        "lifetime_kwh",
        "lifetime_spend",
        "last_session_ts",
    )

    # Branch B: Pure-DataFrame Key Salting for non-null skewed fleet keys
    non_null_salted = sessions_df.filter(F.col("customer_id").isNotNull()).withColumn(
        "salt",
        F.floor(F.rand(seed) * salt_factor).cast("int"),
    )
    dim_exploded = dim.withColumn(
        "salt",
        F.explode(F.sequence(F.lit(0), F.lit(salt_factor - 1))),
    )
    joined_salted = non_null_salted.join(dim_exploded, on=["customer_id", "salt"], how="left")

    stage1 = joined_salted.groupBy(
        "customer_id",
        "salt",
        "customer_name",
        "account_tier",
        "fleet_flag",
    ).agg(
        F.count("session_id").alias("_p_cnt"),
        F.sum("kwh_delivered").alias("_p_kwh"),
        F.sum("total_amount").alias("_p_spend"),
        F.max("event_ts").alias("_p_ts"),
    )
    non_null_final = stage1.groupBy(
        "customer_id",
        "customer_name",
        "account_tier",
        "fleet_flag",
    ).agg(
        F.sum("_p_cnt").alias("lifetime_sessions"),
        F.sum("_p_kwh").alias("lifetime_kwh"),
        F.sum("_p_spend").alias("lifetime_spend"),
        F.max("_p_ts").alias("last_session_ts"),
    )

    return _finalize_fleet_metrics(non_null_final).unionByName(_finalize_fleet_metrics(null_final))


def run_skew_benchmark_suite(
    spark: SparkSession,
    cfg: VoltStreamConfig,
    sessions_df: DataFrame,
    customers_df: DataFrame,
    salt_factor: int | None = None,
    repartition_count: int = 8,
    persist_metrics: bool = True,
) -> tuple[list[SkewBenchmarkResult], DataFrame]:
    """Benchmark Baseline vs Broadcast vs AQE vs Salted+NULL-Isolated skew mitigation."""
    eff_salt = salt_factor or cfg.skew_salt_factor
    run_id = uuid.uuid4().hex[:12]
    now_utc = datetime.now(UTC)
    input_rows = sessions_df.count()

    # Measure partition balance under natural key hashing vs salted composite key hashing
    baseline_profile = measure_partition_skew(sessions_df.repartition(repartition_count, "customer_id"))
    salted_df = (
        sessions_df.withColumn("_cust_key", F.coalesce(F.col("customer_id"), F.lit("GUEST_UNKNOWN")))
        .withColumn("_salt", F.floor(F.rand(42) * eff_salt).cast("int"))
        .repartition(repartition_count, "_cust_key", "_salt")
    )
    salted_profile = measure_partition_skew(salted_df)

    results: list[SkewBenchmarkResult] = []
    salted_output_df: DataFrame | None = None

    # 1. Baseline (AQE disabled, AutoBroadcast disabled, un-salted skewed join/agg)
    prev_aqe = _safe_set_conf(spark, "spark.sql.adaptive.enabled", "false")
    prev_skew = _safe_set_conf(spark, "spark.sql.adaptive.skewJoin.enabled", "false")
    prev_bcast = _safe_set_conf(spark, "spark.sql.autoBroadcastJoinThreshold", "-1")
    try:
        t0 = time.perf_counter()
        out_base = _standard_join_agg(
            sessions_df.repartition(repartition_count, "customer_id"),
            customers_df,
            broadcast_dim=False,
        )
        base_cnt = out_base.count()
        dur_base = int((time.perf_counter() - t0) * 1000)
        results.append(
            SkewBenchmarkResult(
                run_id=run_id,
                scenario="fleet_sessions_x_customers",
                strategy="baseline_unsalted",
                input_rows=input_rows,
                num_partitions=baseline_profile.num_partitions,
                max_partition_rows=baseline_profile.max_partition_rows,
                median_partition_rows=baseline_profile.median_partition_rows,
                p95_partition_rows=baseline_profile.p95_partition_rows,
                skew_ratio=baseline_profile.skew_ratio,
                duration_ms=dur_base,
                output_rows=base_cnt,
                created_at=now_utc,
            )
        )
    finally:
        if prev_aqe is not None:
            _safe_set_conf(spark, "spark.sql.adaptive.enabled", prev_aqe)
        if prev_skew is not None:
            _safe_set_conf(spark, "spark.sql.adaptive.skewJoin.enabled", prev_skew)
        if prev_bcast is not None:
            _safe_set_conf(spark, "spark.sql.autoBroadcastJoinThreshold", prev_bcast)

    # 2. Broadcast Hash Join
    t0 = time.perf_counter()
    out_bhj = _standard_join_agg(sessions_df, customers_df, broadcast_dim=True)
    bhj_cnt = out_bhj.count()
    dur_bhj = int((time.perf_counter() - t0) * 1000)
    results.append(
        SkewBenchmarkResult(
            run_id=run_id,
            scenario="fleet_sessions_x_customers",
            strategy="broadcast_hash_join",
            input_rows=input_rows,
            num_partitions=baseline_profile.num_partitions,
            max_partition_rows=baseline_profile.max_partition_rows,
            median_partition_rows=baseline_profile.median_partition_rows,
            p95_partition_rows=baseline_profile.p95_partition_rows,
            skew_ratio=baseline_profile.skew_ratio,
            duration_ms=dur_bhj,
            output_rows=bhj_cnt,
            created_at=now_utc,
        )
    )

    # 3. Adaptive Query Execution (AQE + skewJoin)
    prev_aqe = _safe_set_conf(spark, "spark.sql.adaptive.enabled", "true")
    prev_skew = _safe_set_conf(spark, "spark.sql.adaptive.skewJoin.enabled", "true")
    prev_bcast = _safe_set_conf(spark, "spark.sql.autoBroadcastJoinThreshold", "-1")
    try:
        t0 = time.perf_counter()
        out_aqe = _standard_join_agg(
            sessions_df.repartition(repartition_count, "customer_id"),
            customers_df,
            broadcast_dim=False,
        )
        aqe_cnt = out_aqe.count()
        dur_aqe = int((time.perf_counter() - t0) * 1000)
        results.append(
            SkewBenchmarkResult(
                run_id=run_id,
                scenario="fleet_sessions_x_customers",
                strategy="aqe_skew_join",
                input_rows=input_rows,
                num_partitions=baseline_profile.num_partitions,
                max_partition_rows=baseline_profile.max_partition_rows,
                median_partition_rows=baseline_profile.median_partition_rows,
                p95_partition_rows=baseline_profile.p95_partition_rows,
                skew_ratio=baseline_profile.skew_ratio,
                duration_ms=dur_aqe,
                output_rows=aqe_cnt,
                created_at=now_utc,
            )
        )
    finally:
        if prev_aqe is not None:
            _safe_set_conf(spark, "spark.sql.adaptive.enabled", prev_aqe)
        if prev_skew is not None:
            _safe_set_conf(spark, "spark.sql.adaptive.skewJoin.enabled", prev_skew)
        if prev_bcast is not None:
            _safe_set_conf(spark, "spark.sql.autoBroadcastJoinThreshold", prev_bcast)

    # 4. Pure-DataFrame Key Salting + Two-Stage Aggregation + NULL-Key Isolation
    t0 = time.perf_counter()
    salted_output_df = build_salted_null_isolated_fleet_agg(
        sessions_df,
        customers_df,
        salt_factor=eff_salt,
    )
    salted_cnt = salted_output_df.count()
    dur_salted = int((time.perf_counter() - t0) * 1000)
    results.append(
        SkewBenchmarkResult(
            run_id=run_id,
            scenario="fleet_sessions_x_customers",
            strategy=f"pure_df_salting_x{eff_salt}_null_isolated",
            input_rows=input_rows,
            num_partitions=salted_profile.num_partitions,
            max_partition_rows=salted_profile.max_partition_rows,
            median_partition_rows=salted_profile.median_partition_rows,
            p95_partition_rows=salted_profile.p95_partition_rows,
            skew_ratio=salted_profile.skew_ratio,
            duration_ms=dur_salted,
            output_rows=salted_cnt,
            created_at=now_utc,
        )
    )

    if persist_metrics:
        row_dfs = [
            spark.range(1).select(
                F.lit(r.run_id).cast(StringType()).alias("run_id"),
                F.lit(r.scenario).cast(StringType()).alias("scenario"),
                F.lit(r.strategy).cast(StringType()).alias("strategy"),
                F.lit(r.input_rows).cast(LongType()).alias("input_rows"),
                F.lit(r.num_partitions).cast(IntegerType()).alias("num_partitions"),
                F.lit(r.max_partition_rows).cast(LongType()).alias("max_partition_rows"),
                F.lit(r.median_partition_rows).cast(DoubleType()).alias("median_partition_rows"),
                F.lit(r.p95_partition_rows).cast(DoubleType()).alias("p95_partition_rows"),
                F.lit(r.skew_ratio).cast(DoubleType()).alias("skew_ratio"),
                F.lit(r.duration_ms).cast(LongType()).alias("duration_ms"),
                F.lit(r.output_rows).cast(LongType()).alias("output_rows"),
                F.lit(r.created_at).cast(TimestampType()).alias("created_at"),
            )
            for r in results
        ]
        bench_df = reduce(lambda a, b: a.unionByName(b), row_dfs)
        write_delta(
            bench_df,
            cfg,
            layer="metadata",
            table_name=SKEW_BENCHMARKS_TABLE,
            mode="append",
        )
        if not cfg.is_databricks:
            cfg.benchmark_output_dir.mkdir(parents=True, exist_ok=True)
            report_path = cfg.benchmark_output_dir / "skew_benchmarks.json"
            payload = [
                {**asdict(r), "created_at": r.created_at.isoformat()} for r in results
            ]
            report_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")

    assert salted_output_df is not None
    return results, salted_output_df
