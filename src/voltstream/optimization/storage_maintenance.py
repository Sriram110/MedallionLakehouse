"""Delta storage maintenance: small-files metrics, OPTIMIZE, Liquid Clustering & VACUUM."""

from __future__ import annotations

import logging
from dataclasses import dataclass

from py4j.protocol import Py4JJavaError
from pyspark.sql import SparkSession
from pyspark.sql.utils import AnalysisException

from voltstream.config import VoltStreamConfig
from voltstream.delta_io import read_delta, write_delta

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class TableFileMetrics:
    """Delta physical file footprint retrieved via `DESCRIBE DETAIL`."""

    table_name: str
    num_files: int
    size_in_bytes: int


@dataclass(frozen=True)
class StorageOptimizationReport:
    """Before/after storage compaction metrics."""

    table_name: str
    pre_files: int
    post_files: int
    pre_bytes: int
    post_bytes: int
    file_reduction_pct: float
    strategy_applied: str
    vacuum_executed: bool


def get_table_file_metrics(
    spark: SparkSession,
    cfg: VoltStreamConfig,
    layer: str,
    table_name: str,
) -> TableFileMetrics:
    """Inspect active Delta file count and size using `DESCRIBE DETAIL`."""
    ref = cfg.sql_table_ref(layer, table_name)
    detail_row = spark.sql(f"DESCRIBE DETAIL {ref}").collect()[0]
    return TableFileMetrics(
        table_name=table_name,
        num_files=int(detail_row["numFiles"]),
        size_in_bytes=int(detail_row["sizeInBytes"]),
    )


def simulate_small_files_fragmentation(
    spark: SparkSession,
    cfg: VoltStreamConfig,
    layer: str,
    table_name: str,
    num_partitions: int = 32,
) -> TableFileMetrics:
    """Intentionally fragment a Delta table across `num_partitions` small files."""
    df = read_delta(spark, cfg, layer, table_name).repartition(num_partitions)
    write_delta(df, cfg, layer=layer, table_name=table_name, mode="overwrite")
    return get_table_file_metrics(spark, cfg, layer, table_name)


def optimize_and_cluster_table(
    spark: SparkSession,
    cfg: VoltStreamConfig,
    layer: str,
    table_name: str,
    cluster_cols: tuple[str, ...] | None = None,
    run_vacuum: bool = False,
    vacuum_retention_hours: int | None = None,
) -> StorageOptimizationReport:
    """Run Delta OPTIMIZE (with Liquid Clustering / ZORDER fallback) and optional VACUUM."""
    ref = cfg.sql_table_ref(layer, table_name)
    pre = get_table_file_metrics(spark, cfg, layer, table_name)
    strategy = "OPTIMIZE"

    detail = spark.sql(f"DESCRIBE DETAIL {ref}").collect()[0]
    existing_clustering = list(detail["clusteringColumns"]) if "clusteringColumns" in detail.asDict() else []

    if existing_clustering:
        spark.sql(f"OPTIMIZE {ref}")
        strategy = f"LIQUID_CLUSTER_OPTIMIZE({','.join(existing_clustering)})"
    elif cluster_cols:
        cols_sql = ", ".join(cluster_cols)
        try:
            spark.sql(f"ALTER TABLE {ref} CLUSTER BY ({cols_sql})")
            spark.sql(f"OPTIMIZE {ref}")
            strategy = f"LIQUID_CLUSTER_OPTIMIZE({cols_sql})"
        except (AnalysisException, Py4JJavaError) as exc:
            logger.info("Liquid Clustering DDL unsupported on %s (%s); falling back to ZORDER", ref, exc)
            spark.sql(f"OPTIMIZE {ref} ZORDER BY ({cols_sql})")
            strategy = f"OPTIMIZE_ZORDER({cols_sql})"
    else:
        spark.sql(f"OPTIMIZE {ref}")

    if run_vacuum:
        ret_hours = cfg.vacuum_retention_hours if vacuum_retention_hours is None else vacuum_retention_hours
        spark.sql(f"VACUUM {ref} RETAIN {int(ret_hours)} HOURS")

    post = get_table_file_metrics(spark, cfg, layer, table_name)
    reduction = (
        round(((pre.num_files - post.num_files) / pre.num_files) * 100.0, 2)
        if pre.num_files > 0
        else 0.0
    )
    return StorageOptimizationReport(
        table_name=table_name,
        pre_files=pre.num_files,
        post_files=post.num_files,
        pre_bytes=pre.size_in_bytes,
        post_bytes=post.size_in_bytes,
        file_reduction_pct=reduction,
        strategy_applied=strategy,
        vacuum_executed=run_vacuum,
    )
