"""Shared dual-runtime Delta Lake read/write/table helpers (Local & Databricks UC)."""

from __future__ import annotations

import logging
from pathlib import Path

from delta.tables import DeltaTable
from py4j.protocol import Py4JJavaError
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.utils import AnalysisException

from voltstream.config import VoltStreamConfig

logger = logging.getLogger(__name__)


def table_exists(
    spark: SparkSession,
    cfg: VoltStreamConfig,
    layer: str,
    table_name: str,
) -> bool:
    """Return True if the target Delta table exists in UC or at its local path."""
    if cfg.is_databricks:
        return spark.catalog.tableExists(cfg.table_name(table_name))
    location = cfg.table_location(layer, table_name)
    assert location is not None
    return DeltaTable.isDeltaTable(spark, location)


def read_delta(
    spark: SparkSession,
    cfg: VoltStreamConfig,
    layer: str,
    table_name: str,
) -> DataFrame:
    """Read a Delta table from Unity Catalog (Databricks) or local path."""
    if cfg.is_databricks:
        return spark.table(cfg.table_name(table_name))
    location = cfg.table_location(layer, table_name)
    assert location is not None
    return spark.read.format("delta").load(location)


def get_delta_table(
    spark: SparkSession,
    cfg: VoltStreamConfig,
    layer: str,
    table_name: str,
) -> DeltaTable:
    """Return a DeltaTable handle for MERGE/OPTIMIZE/VACUUM operations."""
    if cfg.is_databricks:
        return DeltaTable.forName(spark, cfg.table_name(table_name))
    location = cfg.table_location(layer, table_name)
    assert location is not None
    return DeltaTable.forPath(spark, location)


def write_delta(
    df: DataFrame,
    cfg: VoltStreamConfig,
    layer: str,
    table_name: str,
    mode: str = "append",
    merge_schema: bool = False,
    overwrite_schema: bool = False,
    replace_where: str | None = None,
    cluster_by: tuple[str, ...] | None = None,
) -> None:
    """Write a DataFrame to Delta Lake consistently across Local and Databricks runtimes."""
    writer = df.write.format("delta").mode(mode)
    if merge_schema:
        writer = writer.option("mergeSchema", "true")
    if overwrite_schema:
        writer = writer.option("overwriteSchema", "true")
    if replace_where:
        writer = writer.option("replaceWhere", replace_where)

    if cfg.is_databricks:
        if cluster_by and mode == "overwrite":
            writer = writer.clusterBy(*cluster_by)
        writer.saveAsTable(cfg.table_name(table_name))
        return

    location = cfg.table_location(layer, table_name)
    assert location is not None
    Path(location).parent.mkdir(parents=True, exist_ok=True)
    if cluster_by and mode == "overwrite" and hasattr(writer, "clusterBy"):
        # Delta 3.3+ supports Liquid Clustering via clusterBy on DataFrameWriter;
        # fallback cleanly if local path writer rejects clustering metadata.
        try:
            writer.clusterBy(*cluster_by).save(location)
            return
        except (AnalysisException, Py4JJavaError) as exc:
            logger.warning("clusterBy fallback to standard Delta write at %s: %s", location, exc)
    writer.save(location)
