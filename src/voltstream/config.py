"""Dual-runtime configuration for VoltStream Medallion Lakehouse."""

from __future__ import annotations

import os
from functools import lru_cache
from pathlib import Path
from typing import Literal

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


def find_project_root() -> Path:
    """Locate the repository root containing pyproject.toml."""
    current = Path(__file__).resolve()
    for parent in current.parents:
        if (parent / "pyproject.toml").exists():
            return parent
    return Path.cwd()


PROJECT_ROOT = find_project_root()


class VoltStreamConfig(BaseSettings):
    """Typed configuration supporting local PySpark/Delta and Databricks Serverless."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    runtime_mode: Literal["local", "databricks"] = Field(
        default="databricks" if os.environ.get("DATABRICKS_RUNTIME_VERSION") else "local"
    )

    # Local paths
    data_root: Path = Field(default=Path("./data"))
    raw_landing_dir: Path = Field(default=Path("./data/landing"))
    local_delta_root: Path = Field(default=Path("./data/lakehouse"))
    benchmark_output_dir: Path = Field(default=Path("./data/reports"))

    # Optional Google Drive sync bridge
    gdrive_sync_dir: str = Field(default="")
    gdrive_public_folder_url: str = Field(default="")

    # Databricks Free Edition / Unity Catalog settings
    uc_catalog: str = Field(default="workspace")
    uc_schema: str = Field(default="voltstream")
    uc_raw_volume: str = Field(default="/Volumes/workspace/default/raw_landing")

    # Engineering & Pipeline controls
    watermark_lookback_hours: int = Field(default=72, ge=0)
    skew_salt_factor: int = Field(default=8, ge=2, le=128)
    small_file_target_partitions: int = Field(default=32, ge=1, le=256)
    vacuum_retention_hours: int = Field(default=168, ge=0)
    shuffle_partitions_local: int = Field(default=8, ge=1, le=200)
    log_level: str = Field(default="INFO")

    # Windows toolchain overrides
    java_home: str = Field(default="")
    hadoop_home: str = Field(default="")

    @field_validator("data_root", "raw_landing_dir", "local_delta_root", "benchmark_output_dir", mode="before")
    @classmethod
    def _resolve_relative_path(cls, value: str | Path) -> Path:
        path = Path(value)
        if not path.is_absolute():
            return (PROJECT_ROOT / path).resolve()
        return path

    @property
    def is_databricks(self) -> bool:
        """Return True when executing on Databricks Serverless / Unity Catalog."""
        return self.runtime_mode == "databricks"

    def batch_landing_path(self, batch_name: str, dataset: str | None = None) -> str:
        """Return raw landing path for a batch (and optional dataset subfolder) across runtimes."""
        if self.is_databricks:
            base = self.uc_raw_volume.rstrip("/")
            parts = [base, batch_name] + ([dataset] if dataset else [])
            return "/".join(parts)

        base_path = self.raw_landing_dir / batch_name
        if dataset:
            base_path = base_path / dataset
        return base_path.resolve().as_posix()

    def table_location(self, layer: str, table_name: str) -> str | None:
        """Return filesystem Delta location locally, or None for UC managed tables."""
        if self.is_databricks:
            return None
        return (self.local_delta_root / layer / table_name).resolve().as_posix()

    def table_name(self, table_name: str) -> str:
        """Return fully qualified UC table name on Databricks, or plain name locally."""
        if self.is_databricks:
            return f"{self.uc_catalog}.{self.uc_schema}.{table_name}"
        return table_name

    def sql_table_ref(self, layer: str, table_name: str) -> str:
        """Return SQL-selectable reference (UC FQN on Databricks, delta.`path` locally)."""
        if self.is_databricks:
            return f"`{self.uc_catalog}`.`{self.uc_schema}`.`{table_name}`"
        location = self.table_location(layer, table_name)
        return f"delta.`{location}`"

    def ensure_local_directories(self) -> None:
        """Create local directories needed for data generation, lakehouse tables, and reports."""
        if self.is_databricks:
            return
        for path in (
            self.data_root,
            self.raw_landing_dir,
            self.local_delta_root,
            self.benchmark_output_dir,
        ):
            path.mkdir(parents=True, exist_ok=True)


@lru_cache(maxsize=1)
def get_config() -> VoltStreamConfig:
    """Return cached VoltStreamConfig instance."""
    return VoltStreamConfig()
