"""Shared pytest fixtures for local PySpark + Delta Lake testing."""

from __future__ import annotations

from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from voltstream.config import VoltStreamConfig
from voltstream.spark_session import get_spark_session


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> SparkSession:
    """Session-scoped local Spark + Delta session with ANSI SQL enabled."""
    root = tmp_path_factory.mktemp("voltstream_spark")
    cfg = VoltStreamConfig(
        runtime_mode="local",
        data_root=root,
        raw_landing_dir=root / "landing",
        local_delta_root=root / "lakehouse",
        benchmark_output_dir=root / "reports",
        shuffle_partitions_local=4,
    )
    session = get_spark_session(
        app_name="VoltStreamTests",
        config=cfg,
        ansi_enabled=True,
        aqe_enabled=True,
        shuffle_partitions=4,
    )
    yield session
    session.stop()


@pytest.fixture()
def temp_config(tmp_path: Path) -> VoltStreamConfig:
    """Per-test isolated VoltStreamConfig rooted inside pytest tmp_path."""
    cfg = VoltStreamConfig(
        runtime_mode="local",
        data_root=tmp_path / "data",
        raw_landing_dir=tmp_path / "data" / "landing",
        local_delta_root=tmp_path / "data" / "lakehouse",
        benchmark_output_dir=tmp_path / "data" / "reports",
        shuffle_partitions_local=4,
    )
    cfg.ensure_local_directories()
    return cfg
