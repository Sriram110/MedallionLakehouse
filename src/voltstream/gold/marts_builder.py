"""Gold analytical marts builder (Star-schema KPIs, Skew-safe Fleet Mart, Station SLA)."""

from __future__ import annotations

from dataclasses import dataclass, field

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, DoubleType, LongType

from voltstream.config import VoltStreamConfig
from voltstream.delta_io import read_delta, table_exists, write_delta
from voltstream.optimization.skew_lab import build_salted_null_isolated_fleet_agg

SILVER_SESSIONS = "silver_charging_sessions"
SILVER_CUSTOMERS_SCD2 = "silver_customers_scd2"
SILVER_STATIONS = "silver_stations"

GOLD_DAILY_REVENUE = "gold_daily_revenue_kpis"
GOLD_FLEET_ANALYTICS = "gold_fleet_skew_analytics"
GOLD_STATION_SLA = "gold_station_utilization_sla"


@dataclass(frozen=True)
class GoldBuildResult:
    """Summary of Gold analytical mart builds."""

    daily_revenue_rows: int
    fleet_analytics_rows: int
    station_sla_rows: int
    recomputed_dates: list[str] = field(default_factory=list)


def _conformed_latest_customers(customers_scd2_df: DataFrame) -> DataFrame:
    """Select one canonical row per `customer_id` (preferring active, highest op_seq)."""
    w = Window.partitionBy("customer_id").orderBy(
        F.col("is_current").desc(),
        F.col("last_op_seq").desc(),
    )
    return (
        customers_scd2_df.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .select("customer_id", "customer_name", "account_tier", "fleet_flag")
    )


def build_daily_revenue_kpis(
    spark: SparkSession,
    cfg: VoltStreamConfig,
    impacted_dates: list[str] | None = None,
) -> int:
    """Build or incrementally recompute impacted dates in `gold_daily_revenue_kpis`."""
    sessions_df = read_delta(spark, cfg, "silver", SILVER_SESSIONS)
    if impacted_dates and table_exists(spark, cfg, "gold", GOLD_DAILY_REVENUE):
        sessions_df = sessions_df.filter(F.col("event_date").cast("string").isin(impacted_dates))

    customers_df = _conformed_latest_customers(read_delta(spark, cfg, "silver", SILVER_CUSTOMERS_SCD2))
    stations_df = read_delta(spark, cfg, "silver", SILVER_STATIONS).select("station_id", "operator_zone")

    enriched = (
        sessions_df.join(F.broadcast(stations_df), on="station_id", how="left")
        .join(F.broadcast(customers_df), on="customer_id", how="left")
        .withColumn(
            "operator_zone",
            F.coalesce(F.col("operator_zone"), F.lit("UNKNOWN_ZONE")),
        )
        .withColumn(
            "account_tier",
            F.when(F.col("customer_id").isNull(), F.lit("GUEST")).otherwise(
                F.coalesce(F.col("account_tier"), F.lit("UNREGISTERED"))
            ),
        )
        .withColumn(
            "_is_late_arrival",
            F.when(
                (F.unix_timestamp("_updated_ts") - F.unix_timestamp("event_ts")) >= 86400,
                F.lit(1),
            ).otherwise(F.lit(0)),
        )
    )

    kpis_df = enriched.groupBy(
        "event_date",
        "operator_zone",
        "account_tier",
        "charger_type",
    ).agg(
        F.count("session_id").cast(LongType()).alias("total_sessions"),
        F.sum("kwh_delivered").cast(DecimalType(18, 3)).alias("total_kwh"),
        F.sum("total_amount").cast(DecimalType(18, 2)).alias("gross_revenue"),
        F.round(F.avg("total_amount"), 2).cast(DecimalType(12, 2)).alias("avg_ticket_size"),
        F.sum("_is_late_arrival").cast(LongType()).alias("late_arrival_sessions"),
    )

    if impacted_dates and table_exists(spark, cfg, "gold", GOLD_DAILY_REVENUE):
        dates_sql = ", ".join(f"DATE '{d}'" for d in impacted_dates)
        write_delta(
            kpis_df,
            cfg,
            layer="gold",
            table_name=GOLD_DAILY_REVENUE,
            mode="overwrite",
            replace_where=f"event_date IN ({dates_sql})",
        )
    else:
        write_delta(
            kpis_df,
            cfg,
            layer="gold",
            table_name=GOLD_DAILY_REVENUE,
            mode="overwrite",
            cluster_by=("event_date", "operator_zone"),
        )

    return read_delta(spark, cfg, "gold", GOLD_DAILY_REVENUE).count()


def build_fleet_skew_analytics(
    spark: SparkSession,
    cfg: VoltStreamConfig,
    salt_factor: int | None = None,
) -> int:
    """Build `gold_fleet_skew_analytics` using Pure-DF Salting + NULL-Key Isolation."""
    sessions_df = read_delta(spark, cfg, "silver", SILVER_SESSIONS)
    customers_df = _conformed_latest_customers(read_delta(spark, cfg, "silver", SILVER_CUSTOMERS_SCD2))

    fleet_df = build_salted_null_isolated_fleet_agg(
        sessions_df=sessions_df,
        customers_df=customers_df,
        salt_factor=salt_factor or cfg.skew_salt_factor,
    )
    write_delta(
        fleet_df,
        cfg,
        layer="gold",
        table_name=GOLD_FLEET_ANALYTICS,
        mode="overwrite",
        cluster_by=("account_tier", "customer_id"),
    )
    return read_delta(spark, cfg, "gold", GOLD_FLEET_ANALYTICS).count()


def build_station_utilization_sla(
    spark: SparkSession,
    cfg: VoltStreamConfig,
) -> int:
    """Build `gold_station_utilization_sla` tracking throughput, carbon & ingest lag."""
    sessions_df = read_delta(spark, cfg, "silver", SILVER_SESSIONS)
    stations_df = read_delta(spark, cfg, "silver", SILVER_STATIONS).select(
        "station_id", "station_name", "city"
    )

    sla_df = (
        sessions_df.join(F.broadcast(stations_df), on="station_id", how="left")
        .withColumn("station_name", F.coalesce(F.col("station_name"), F.lit("Unknown Station")))
        .withColumn("city", F.coalesce(F.col("city"), F.lit("Unknown")))
        .withColumn(
            "_carbon_g",
            F.col("kwh_delivered").cast(DoubleType())
            * F.coalesce(F.col("grid_carbon_g_per_kwh"), F.lit(0.0)),
        )
        .withColumn(
            "_ingest_lag_hours",
            (F.unix_timestamp("_updated_ts") - F.unix_timestamp("event_ts")) / F.lit(3600.0),
        )
        .groupBy("station_id", "station_name", "city", "event_date")
        .agg(
            F.count("session_id").cast(LongType()).alias("session_count"),
            F.sum("kwh_delivered").cast(DecimalType(18, 3)).alias("total_kwh"),
            F.round(F.sum("_carbon_g"), 2).cast(DoubleType()).alias("estimated_carbon_g"),
            F.round(F.max("_ingest_lag_hours"), 2).cast(DoubleType()).alias("max_ingest_lag_hours"),
        )
    )
    write_delta(
        sla_df,
        cfg,
        layer="gold",
        table_name=GOLD_STATION_SLA,
        mode="overwrite",
        cluster_by=("event_date", "station_id"),
    )
    return read_delta(spark, cfg, "gold", GOLD_STATION_SLA).count()


def build_all_gold_marts(
    spark: SparkSession,
    cfg: VoltStreamConfig,
    impacted_dates: list[str] | None = None,
    salt_factor: int | None = None,
) -> GoldBuildResult:
    """Build all three Gold analytical marts cleanly."""
    daily_rows = build_daily_revenue_kpis(spark, cfg, impacted_dates=impacted_dates)
    fleet_rows = build_fleet_skew_analytics(spark, cfg, salt_factor=salt_factor)
    station_rows = build_station_utilization_sla(spark, cfg)
    return GoldBuildResult(
        daily_revenue_rows=daily_rows,
        fleet_analytics_rows=fleet_rows,
        station_sla_rows=station_rows,
        recomputed_dates=impacted_dates or [],
    )
