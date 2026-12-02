"""Bronze layer ELT ingestion with string-safe reads, audit columns, and schema evolution."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import NullType, StringType
from pyspark.sql.utils import AnalysisException

from voltstream.config import VoltStreamConfig
from voltstream.delta_io import read_delta, table_exists, write_delta


@dataclass(frozen=True)
class BronzeIngestResult:
    """Summary of raw files appended to a Bronze Delta table for one batch."""

    batch_id: str
    dataset: str
    bronze_table: str
    rows_ingested: int
    columns_count: int


DATASET_TO_BRONZE = {
    "charging_sessions": ("bronze_charging_sessions", "json"),
    "customers_cdc": ("bronze_customers_cdc", "json"),
    "stations_dim": ("bronze_stations", "csv"),
}


def _landing_has_files(spark: SparkSession, cfg: VoltStreamConfig, landing_path: str) -> bool:
    """Check whether a landing directory exists and contains data files."""
    if not cfg.is_databricks:
        p = Path(landing_path)
        if not p.exists():
            return False
        return any(f.is_file() and not f.name.startswith(".") for f in p.rglob("*"))

    try:
        spark.read.format("binaryFile").load(landing_path).limit(1).collect()
        return True
    except AnalysisException:
        return False


def _normalize_nulltype_columns(df: DataFrame) -> DataFrame:
    """Cast NullType columns (e.g. all-null drifted JSON fields) to StringType for Delta."""
    exprs = [
        F.col(field.name).cast(StringType()).alias(field.name)
        if isinstance(field.dataType, NullType)
        else F.col(field.name)
        for field in df.schema.fields
    ]
    return df.select(*exprs)


def _read_raw_string_safe(
    spark: SparkSession,
    landing_path: str,
    file_format: str,
) -> DataFrame:
    """Read raw JSON, CSV, or Parquet without fragile ANSI numeric/timestamp parsing."""
    if file_format == "json":
        df = (
            spark.read.option("primitivesAsString", "true")
            .option("mode", "PERMISSIVE")
            .json(landing_path)
        )
    elif file_format == "csv":
        df = (
            spark.read.option("header", "true")
            .option("inferSchema", "false")
            .option("mode", "PERMISSIVE")
            .csv(landing_path)
        )
    elif file_format == "parquet":
        df = spark.read.parquet(landing_path)
        df = df.select([F.col(c).cast(StringType()).alias(c) for c in df.columns])
    else:
        raise ValueError(f"Unsupported raw landing format: {file_format}")

    return _normalize_nulltype_columns(df)


def _attach_bronze_audit_columns(
    df: DataFrame,
    batch_id: str,
    ingest_ts: datetime,
) -> DataFrame:
    """Attach standard ELT audit columns and full JSON raw payload snapshot."""
    data_cols = list(df.columns)
    source_file_col = F.col("_metadata.file_path")

    return (
        df.withColumn("_raw_payload_json", F.to_json(F.struct(*[F.col(c) for c in data_cols])))
        .withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_ingest_ts", F.lit(ingest_ts).cast("timestamp"))
        .withColumn("_source_file", source_file_col)
    )


def ingest_dataset_to_bronze(
    spark: SparkSession,
    cfg: VoltStreamConfig,
    batch_id: str,
    dataset: str,
    file_format: str | None = None,
    ingest_ts: datetime | None = None,
    skip_if_batch_exists: bool = False,
) -> BronzeIngestResult:
    """Ingest one dataset for a batch into its append-only Bronze Delta table."""
    if dataset not in DATASET_TO_BRONZE:
        raise ValueError(f"Unknown dataset '{dataset}'. Expected one of {list(DATASET_TO_BRONZE)}")

    bronze_table, default_fmt = DATASET_TO_BRONZE[dataset]
    fmt = file_format or default_fmt
    landing_path = cfg.batch_landing_path(batch_id, dataset)

    if skip_if_batch_exists and table_exists(spark, cfg, "bronze", bronze_table):
        existing_cnt = (
            read_delta(spark, cfg, "bronze", bronze_table)
            .filter(F.col("_batch_id") == batch_id)
            .count()
        )
        if existing_cnt > 0:
            cols_cnt = len(read_delta(spark, cfg, "bronze", bronze_table).columns)
            return BronzeIngestResult(
                batch_id=batch_id,
                dataset=dataset,
                bronze_table=bronze_table,
                rows_ingested=0,
                columns_count=cols_cnt,
            )

    if not _landing_has_files(spark, cfg, landing_path):
        return BronzeIngestResult(
            batch_id=batch_id,
            dataset=dataset,
            bronze_table=bronze_table,
            rows_ingested=0,
            columns_count=0,
        )

    effective_ingest_ts = ingest_ts or datetime.now(UTC)
    raw_df = _read_raw_string_safe(spark, landing_path, fmt)
    bronze_df = _attach_bronze_audit_columns(raw_df, batch_id=batch_id, ingest_ts=effective_ingest_ts)

    row_count = bronze_df.count()
    if row_count > 0:
        write_delta(
            bronze_df,
            cfg,
            layer="bronze",
            table_name=bronze_table,
            mode="append",
            merge_schema=True,
        )

    return BronzeIngestResult(
        batch_id=batch_id,
        dataset=dataset,
        bronze_table=bronze_table,
        rows_ingested=row_count,
        columns_count=len(bronze_df.columns),
    )


def ingest_batch_to_bronze(
    spark: SparkSession,
    cfg: VoltStreamConfig,
    batch_id: str,
    ingest_ts: datetime | None = None,
    skip_if_batch_exists: bool = False,
) -> list[BronzeIngestResult]:
    """Ingest all available datasets (sessions, customers CDC, stations) for a batch."""
    results: list[BronzeIngestResult] = []
    for dataset in DATASET_TO_BRONZE:
        results.append(
            ingest_dataset_to_bronze(
                spark=spark,
                cfg=cfg,
                batch_id=batch_id,
                dataset=dataset,
                ingest_ts=ingest_ts,
                skip_if_batch_exists=skip_if_batch_exists,
            )
        )
    return results
