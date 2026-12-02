"""Unit tests for the synthetic enterprise chaos generator."""

from __future__ import annotations

import json
from pathlib import Path

from voltstream.generator.synthetic_chaos import (
    HOT_FLEET_CUSTOMERS,
    generate_all_batches,
)


def _read_jsonl(path: Path) -> list[dict]:
    with path.open("r", encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


def test_batches_are_deterministic(tmp_path: Path) -> None:
    dir_a = tmp_path / "run_a"
    dir_b = tmp_path / "run_b"

    stats_a = generate_all_batches(dir_a, seed=42)
    stats_b = generate_all_batches(dir_b, seed=42)

    assert stats_a == stats_b
    assert (dir_a / "batch_002" / "charging_sessions" / "part-000.json").read_text(
        encoding="utf-8"
    ) == (dir_b / "batch_002" / "charging_sessions" / "part-000.json").read_text(
        encoding="utf-8"
    )


def test_batch_1_baseline_counts(tmp_path: Path) -> None:
    stats = generate_all_batches(tmp_path, seed=42)
    b1 = stats[0]

    assert b1.batch_id == "batch_001"
    assert b1.stations_rows == 20
    assert b1.customers_cdc_rows == 100
    assert b1.sessions_rows == 2000
    assert b1.corrupt_rows == 0

    cdc_rows = _read_jsonl(tmp_path / "batch_001" / "customers_cdc" / "part-000.json")
    assert all(row["op_type"] == "I" for row in cdc_rows)


def test_batch_2_skew_cdc_duplicates_and_late_events(tmp_path: Path) -> None:
    stats = generate_all_batches(tmp_path, seed=42)
    b2 = stats[1]

    assert b2.sessions_rows == 5000
    assert b2.duplicate_session_rows == 150
    assert b2.late_arrival_rows == 200

    sessions = _read_jsonl(tmp_path / "batch_002" / "charging_sessions" / "part-000.json")
    skewed_count = sum(
        1
        for r in sessions
        if r["customer_id"] in HOT_FLEET_CUSTOMERS or r["customer_id"] is None
    )
    # 80% skewed concentration (hot fleet customers + NULL guest sessions)
    assert skewed_count / len(sessions) >= 0.78

    late_dates = [r for r in sessions if r["batch_date"] == "2026-11-26"]
    assert len(late_dates) == 200

    distinct_ids = {r["session_id"] for r in sessions}
    assert len(sessions) - len(distinct_ids) == 150

    cdc_rows = _read_jsonl(tmp_path / "batch_002" / "customers_cdc" / "part-000.json")
    op_types = {r["op_type"] for r in cdc_rows}
    assert op_types == {"I", "U", "D"}
    cust_11_ops = [r for r in cdc_rows if r["customer_id"] == "CUST-011"]
    assert len(cust_11_ops) == 2
    assert cust_11_ops[1]["account_tier"] == "ENTERPRISE_FLEET"


def test_batch_3_schema_drift_corrupt_rows_and_small_files(tmp_path: Path) -> None:
    stats = generate_all_batches(tmp_path, seed=42, small_file_parts=32)
    b3 = stats[2]

    assert b3.sessions_rows == 1500
    assert b3.sessions_files == 32
    assert b3.corrupt_rows == 60
    assert b3.schema_drift_columns == ["promo_code", "grid_carbon_g_per_kwh"]

    part_files = sorted((tmp_path / "batch_003" / "charging_sessions").glob("part-*.json"))
    assert len(part_files) == 32

    all_rows = [row for pf in part_files for row in _read_jsonl(pf)]
    assert len(all_rows) == 1500
    assert all("promo_code" in row and "grid_carbon_g_per_kwh" in row for row in all_rows)
    assert any(row["kwh_delivered"] == "NaN_CORRUPT" for row in all_rows)
    assert any(row["total_amount"] == "$INVALID_AMT" for row in all_rows)
    assert any(row["session_id"] is None for row in all_rows)
