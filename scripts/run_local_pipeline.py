"""End-to-end local Medallion Lakehouse runner (Batches 1 -> 2 -> 3 + Skew Lab + Optimize + Gold + DQ)."""

from __future__ import annotations

import argparse
import json
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path

from voltstream.config import VoltStreamConfig, get_config
from voltstream.delta_io import read_delta
from voltstream.generator.synthetic_chaos import generate_all_batches
from voltstream.gold.marts_builder import _conformed_latest_customers, build_all_gold_marts
from voltstream.ingestion.bronze_loader import ingest_batch_to_bronze
from voltstream.optimization.skew_lab import run_skew_benchmark_suite
from voltstream.optimization.storage_maintenance import (
    optimize_and_cluster_table,
    simulate_small_files_fragmentation,
)
from voltstream.quality.reconciliation import verify_batch_reconciliation
from voltstream.silver.customers_cdc_scd2 import (
    SILVER_CUSTOMERS_SCD2,
    process_silver_customers_cdc,
)
from voltstream.silver.sessions_processor import SILVER_SESSIONS, process_silver_sessions
from voltstream.silver.stations_processor import process_silver_stations
from voltstream.spark_session import get_spark_session


def run_end_to_end_pipeline(
    cfg: VoltStreamConfig,
    regenerate: bool = False,
    simulate_fragmentation: bool = True,
) -> dict:
    """Execute full Batches 1-3 pipeline locally and return structured telemetry summary."""
    cfg.ensure_local_directories()

    if regenerate or not (cfg.raw_landing_dir / "batch_001").exists():
        generate_all_batches(
            landing_dir=cfg.raw_landing_dir,
            seed=42,
            small_file_parts=cfg.small_file_target_partitions,
        )

    spark = get_spark_session(app_name="VoltStreamEndToEndLocal", config=cfg, ansi_enabled=True)
    batch_schedule = (
        ("batch_001", datetime(2026, 11, 27, 12, 0, 0, tzinfo=UTC)),
        ("batch_002", datetime(2026, 11, 29, 12, 0, 0, tzinfo=UTC)),
        ("batch_003", datetime(2026, 11, 30, 12, 0, 0, tzinfo=UTC)),
    )

    batch_reports: list[dict] = []
    try:
        for batch_id, ingest_ts in batch_schedule:
            ingest_batch_to_bronze(
                spark, cfg, batch_id=batch_id, ingest_ts=ingest_ts, skip_if_batch_exists=True
            )
            stn_res = process_silver_stations(spark, cfg, batch_id=batch_id)
            cdc_res = process_silver_customers_cdc(spark, cfg, batch_id=batch_id)
            sess_res = process_silver_sessions(spark, cfg, batch_id=batch_id)

            gold_res = build_all_gold_marts(
                spark,
                cfg,
                impacted_dates=sess_res.impacted_event_dates if batch_id != "batch_001" else None,
            )
            dq_res = verify_batch_reconciliation(spark, cfg, sess_res, raise_on_failure=True)
            batch_reports.append(
                {
                    "batch_id": batch_id,
                    "stations": asdict(stn_res),
                    "customers_cdc": asdict(cdc_res),
                    "sessions": asdict(sess_res),
                    "gold": asdict(gold_res),
                    "reconciliation": asdict(dq_res),
                }
            )

        sessions_df = read_delta(spark, cfg, "silver", SILVER_SESSIONS)
        customers_df = _conformed_latest_customers(
            read_delta(spark, cfg, "silver", SILVER_CUSTOMERS_SCD2)
        )
        skew_results, _ = run_skew_benchmark_suite(
            spark=spark,
            cfg=cfg,
            sessions_df=sessions_df,
            customers_df=customers_df,
            salt_factor=cfg.skew_salt_factor,
            repartition_count=8,
            persist_metrics=True,
        )

        if simulate_fragmentation:
            simulate_small_files_fragmentation(
                spark,
                cfg,
                layer="silver",
                table_name=SILVER_SESSIONS,
                num_partitions=cfg.small_file_target_partitions,
            )
        storage_report = optimize_and_cluster_table(
            spark=spark,
            cfg=cfg,
            layer="silver",
            table_name=SILVER_SESSIONS,
            cluster_cols=("event_date", "station_id"),
            run_vacuum=True,
            vacuum_retention_hours=0,
        )

        summary = {
            "runtime_mode": cfg.runtime_mode,
            "batches": batch_reports,
            "skew_benchmarks": [
                {**asdict(r), "created_at": r.created_at.isoformat()} for r in skew_results
            ],
            "storage_optimization": asdict(storage_report),
        }
        report_file = cfg.benchmark_output_dir / "pipeline_e2e_summary.json"
        report_file.write_text(json.dumps(summary, indent=2), encoding="utf-8")
        return summary
    finally:
        spark.stop()


def main() -> None:
    base_cfg = get_config()
    parser = argparse.ArgumentParser(description="Run full VoltStream Medallion pipeline locally.")
    parser.add_argument("--regenerate", action="store_true", help="Regenerate Batches 1-3 raw files.")
    parser.add_argument(
        "--data-root",
        type=Path,
        default=None,
        help="Optional custom DATA_ROOT override.",
    )
    args = parser.parse_args()

    cfg = (
        VoltStreamConfig(
            runtime_mode="local",
            data_root=args.data_root,
            raw_landing_dir=args.data_root / "landing",
            local_delta_root=args.data_root / "lakehouse",
            benchmark_output_dir=args.data_root / "reports",
        )
        if args.data_root
        else base_cfg
    )
    summary = run_end_to_end_pipeline(cfg=cfg, regenerate=args.regenerate)
    print(
        json.dumps(
            {
                "final_silver_sessions": summary["batches"][-1]["sessions"]["silver_total_rows"],
                "final_scd2_versions": summary["batches"][-1]["customers_cdc"]["silver_total_versions"],
                "reconciliation_passed": all(b["reconciliation"]["passed"] for b in summary["batches"]),
                "skew_benchmarks": summary["skew_benchmarks"],
                "storage_optimization": summary["storage_optimization"],
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
