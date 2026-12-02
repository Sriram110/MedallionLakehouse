"""Serverless-compatible SparkSession factory for Local Delta and Databricks."""

from __future__ import annotations

import os
import sys
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from voltstream.config import PROJECT_ROOT, VoltStreamConfig, get_config


def _find_windows_java_home(configured: str) -> str | None:
    """Locate JDK 17+ on Windows (configured override, .tools/, or Program Files)."""
    candidates: list[Path] = []
    if configured:
        candidates.append(Path(configured))
    env_java = os.environ.get("JAVA_HOME")
    if env_java:
        candidates.append(Path(env_java))

    tools_dir = PROJECT_ROOT / ".tools"
    if tools_dir.exists():
        candidates.extend(sorted(tools_dir.glob("jdk*"), reverse=True))

    for base in (
        Path("C:/Program Files/Eclipse Adoptium"),
        Path("C:/Program Files/Microsoft"),
        Path("C:/Program Files/Java"),
    ):
        if base.exists():
            candidates.extend(sorted(base.glob("jdk*17*"), reverse=True))
            candidates.extend(sorted(base.glob("jdk*21*"), reverse=True))
            candidates.extend(sorted(base.glob("jdk*"), reverse=True))

    for candidate in candidates:
        java_exe = candidate / "bin" / ("java.exe" if os.name == "nt" else "java")
        if java_exe.exists():
            return str(candidate.resolve())
    return None


def _find_windows_hadoop_home(configured: str) -> str | None:
    """Locate optional Hadoop winutils directory on Windows if staged locally."""
    candidates: list[Path] = []
    if configured:
        candidates.append(Path(configured))
    env_hadoop = os.environ.get("HADOOP_HOME")
    if env_hadoop:
        candidates.append(Path(env_hadoop))

    tools_dir = PROJECT_ROOT / ".tools"
    if tools_dir.exists():
        candidates.extend(sorted(tools_dir.glob("hadoop*"), reverse=True))

    for candidate in candidates:
        if (candidate / "bin" / "winutils.exe").exists():
            return str(candidate.resolve())
    return None


def configure_local_jvm_env(config: VoltStreamConfig) -> None:
    """Ensure JAVA_HOME (and optional HADOOP_HOME) are exported for local Spark."""
    java_home = _find_windows_java_home(config.java_home)
    if java_home:
        os.environ["JAVA_HOME"] = java_home
        java_bin = str(Path(java_home) / "bin")
        path_entries = os.environ.get("PATH", "").split(os.pathsep)
        if java_bin not in path_entries:
            os.environ["PATH"] = f"{java_bin}{os.pathsep}{os.environ.get('PATH', '')}"

    if os.name == "nt":
        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
        os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
        hadoop_home = _find_windows_hadoop_home(config.hadoop_home)
        if hadoop_home:
            os.environ["HADOOP_HOME"] = hadoop_home
            os.environ["hadoop.home.dir"] = hadoop_home
            hadoop_bin = str(Path(hadoop_home) / "bin")
            path_entries = os.environ.get("PATH", "").split(os.pathsep)
            if hadoop_bin not in path_entries:
                os.environ["PATH"] = f"{hadoop_bin}{os.pathsep}{os.environ.get('PATH', '')}"


def get_spark_session(
    app_name: str = "VoltStreamMedallion",
    config: VoltStreamConfig | None = None,
    ansi_enabled: bool = True,
    aqe_enabled: bool = True,
    shuffle_partitions: int | None = None,
) -> SparkSession:
    """Return an active Databricks Serverless session or build a local Delta SparkSession.

    Note: Never calls `.rdd` or `.cache()` so behavior mirrors Databricks Free Edition
    Serverless Spark Connect constraints, including ANSI SQL mode enabled by default.
    """
    cfg = config or get_config()

    if cfg.is_databricks or os.environ.get("DATABRICKS_RUNTIME_VERSION"):
        active = SparkSession.getActiveSession()
        if active is not None:
            return active
        return SparkSession.builder.appName(app_name).getOrCreate()

    configure_local_jvm_env(cfg)
    cfg.ensure_local_directories()

    warehouse_dir = (cfg.data_root / "spark-warehouse").resolve().as_uri()
    ivy_dir = (PROJECT_ROOT / ".tools" / "ivy2").resolve()
    ivy_dir.mkdir(parents=True, exist_ok=True)
    cached_jars = sorted((ivy_dir / "jars").glob("*.jar"))
    partitions = shuffle_partitions or cfg.shuffle_partitions_local

    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[4]")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.jars.ivy", ivy_dir.as_posix())
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.ansi.enabled", str(ansi_enabled).lower())
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.adaptive.enabled", str(aqe_enabled).lower())
        .config("spark.sql.adaptive.skewJoin.enabled", str(aqe_enabled).lower())
        .config("spark.sql.shuffle.partitions", str(partitions))
        .config("spark.sql.warehouse.dir", warehouse_dir)
        .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", "2g")
    )

    if cached_jars:
        # Use cached local Delta JARs directly (file:/// URIs) to avoid online Ivy lookups.
        builder = builder.config("spark.jars", ",".join(jar.resolve().as_uri() for jar in cached_jars))
        spark = builder.getOrCreate()
    else:
        spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
