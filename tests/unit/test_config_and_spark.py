"""Unit tests for dual-runtime config, Delta Spark session, and Drive sync helper."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from scripts.drive_sync import sync_directories
from voltstream.config import VoltStreamConfig


def test_config_dual_runtime_paths(tmp_path: Path) -> None:
    local_cfg = VoltStreamConfig(
        runtime_mode="local",
        data_root=tmp_path,
        raw_landing_dir=tmp_path / "landing",
        local_delta_root=tmp_path / "lakehouse",
    )
    assert not local_cfg.is_databricks
    assert local_cfg.batch_landing_path("batch_001", "charging_sessions").endswith(
        "landing/batch_001/charging_sessions"
    )
    assert local_cfg.sql_table_ref("bronze", "raw_sessions").startswith("delta.`")

    db_cfg = VoltStreamConfig(
        runtime_mode="databricks",
        uc_catalog="workspace",
        uc_schema="voltstream",
        uc_raw_volume="/Volumes/workspace/default/raw_landing",
    )
    assert db_cfg.is_databricks
    assert (
        db_cfg.batch_landing_path("batch_001", "charging_sessions")
        == "/Volumes/workspace/default/raw_landing/batch_001/charging_sessions"
    )
    assert db_cfg.table_location("silver", "silver_charging_sessions") is None
    assert (
        db_cfg.sql_table_ref("silver", "silver_charging_sessions")
        == "`workspace`.`voltstream`.`silver_charging_sessions`"
    )


def test_local_spark_delta_and_ansi_try_cast(spark: SparkSession, tmp_path: Path) -> None:
    assert spark.conf.get("spark.sql.ansi.enabled") == "true"

    delta_path = (tmp_path / "smoke_delta").as_posix()
    df = spark.createDataFrame(
        [("1", "12.5"), ("2", "NaN_CORRUPT")],
        schema=["id", "raw_kwh"],
    ).withColumn("parsed_kwh", F.expr("try_cast(raw_kwh as decimal(12,3))"))

    df.write.format("delta").mode("overwrite").save(delta_path)
    loaded = spark.read.format("delta").load(delta_path).orderBy("id").collect()

    assert len(loaded) == 2
    assert float(loaded[0]["parsed_kwh"]) == 12.5
    assert loaded[1]["parsed_kwh"] is None


def test_drive_sync_copies_files_and_supports_dry_run(tmp_path: Path) -> None:
    src = tmp_path / "local_landing"
    dst = tmp_path / "gdrive_mirror"
    (src / "batch_001").mkdir(parents=True)
    (src / "batch_001" / "sample.json").write_text('{"ok": true}\n', encoding="utf-8")

    dry_copied = sync_directories(src, dst, dry_run=True)
    assert len(dry_copied) == 1
    assert not (dst / "batch_001" / "sample.json").exists()

    copied = sync_directories(src, dst, dry_run=False)
    assert len(copied) == 1
    assert (dst / "batch_001" / "sample.json").read_text(encoding="utf-8") == '{"ok": true}\n'

    # Second run is a no-op since size & mtime match
    copied_again = sync_directories(src, dst, dry_run=False)
    assert copied_again == []
