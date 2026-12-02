"""Deterministic synthetic enterprise data & chaos generator for VoltStream.

Emits Batches 1, 2, and 3 across three feeds (`stations_dim`, `customers_cdc`,
`charging_sessions`) designed to exercise core Data Engineering scenarios:
- Batch 1: Clean baseline Lakehouse load
- Batch 2: Zipfian + NULL hot-key data skew, intra-batch duplicates, multi-op CDC
  (Insert/Update/Delete + no-op updates), and 72h late-arriving sessions
- Batch 3: Schema drift (new columns), ANSI-violating corrupt strings, negative/null
  domain violations, and 32 fragmented small files
"""

from __future__ import annotations

import csv
import json
import random
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

HOT_FLEET_CUSTOMERS = ("CUST-001", "CUST-002", "CUST-003")
ALL_REGIONS = ("NORTH", "SOUTH", "EAST", "WEST")
CHARGER_TYPES = ("DC_FAST", "LEVEL_2")
PROMO_CODES = (None, "FLEET10", "GREEN20", "NIGHTOWL")


@dataclass(frozen=True)
class BatchStats:
    """Deterministic manifest counts for a generated batch."""

    batch_id: str
    stations_rows: int
    customers_cdc_rows: int
    sessions_rows: int
    sessions_files: int
    duplicate_session_rows: int = 0
    late_arrival_rows: int = 0
    skew_hot_key_rows: int = 0
    skew_null_customer_rows: int = 0
    corrupt_rows: int = 0
    schema_drift_columns: list[str] = field(default_factory=list)


def _iso(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _write_jsonl(path: Path, records: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as f:
        for rec in records:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")


def _write_csv(path: Path, fieldnames: list[str], records: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(records)


def _build_stations(start_idx: int, end_idx: int) -> list[dict[str, Any]]:
    cities = [
        ("Austin", "TX", "SOUTH"),
        ("Seattle", "WA", "WEST"),
        ("Chicago", "IL", "NORTH"),
        ("Boston", "MA", "EAST"),
        ("Denver", "CO", "WEST"),
    ]
    power_choices = (50, 150, 350)
    rows: list[dict[str, Any]] = []
    for idx in range(start_idx, end_idx + 1):
        city, state, zone = cities[(idx - 1) % len(cities)]
        rows.append(
            {
                "station_id": f"STN-{idx:03d}",
                "station_name": f"VoltStream Hub {city} #{idx:02d}",
                "city": city,
                "state": state,
                "power_kw": power_choices[(idx - 1) % len(power_choices)],
                "operator_zone": zone,
            }
        )
    return rows


def _make_session_row(
    rng: random.Random,
    session_id: str,
    customer_id: str | None,
    station_id: str,
    event_dt: datetime,
    include_drift: bool = False,
) -> dict[str, Any]:
    charger = rng.choice(CHARGER_TYPES)
    kwh = round(rng.uniform(12.0, 95.0) if charger == "DC_FAST" else rng.uniform(4.0, 35.0), 3)
    unit_price = round(rng.uniform(0.32, 0.54) if charger == "DC_FAST" else rng.uniform(0.18, 0.29), 4)
    total_amount = round(kwh * unit_price, 2)
    row: dict[str, Any] = {
        "session_id": session_id,
        "customer_id": customer_id,
        "station_id": station_id,
        "charger_type": charger,
        "kwh_delivered": kwh,
        "unit_price": unit_price,
        "total_amount": total_amount,
        "currency": "USD",
        "event_ts": _iso(event_dt),
        "batch_date": event_dt.strftime("%Y-%m-%d"),
    }
    if include_drift:
        row["promo_code"] = rng.choice(PROMO_CODES)
        row["grid_carbon_g_per_kwh"] = round(rng.uniform(140.0, 460.0), 2)
    return row


def generate_batch_1(landing_dir: Path, seed: int = 42) -> BatchStats:
    """Generate Batch 1 (baseline clean load across all three feeds)."""
    rng = random.Random(seed)
    batch_id = "batch_001"
    batch_root = landing_dir / batch_id

    stations = _build_stations(1, 20)
    _write_csv(
        batch_root / "stations_dim" / "stations.csv",
        ["station_id", "station_name", "city", "state", "power_kw", "operator_zone"],
        stations,
    )

    tiers = ("STANDARD", "PRO", "ENTERPRISE_FLEET")
    base_cdc_dt = datetime(2026, 11, 25, 8, 0, 0, tzinfo=UTC)
    customers_cdc: list[dict[str, Any]] = []
    for idx in range(1, 101):
        tier = "ENTERPRISE_FLEET" if idx <= 10 else tiers[idx % len(tiers)]
        customers_cdc.append(
            {
                "customer_id": f"CUST-{idx:03d}",
                "customer_name": f"Volt User {idx:03d}" if idx > 10 else f"Enterprise Fleet {idx:02d}",
                "account_tier": tier,
                "fleet_flag": tier == "ENTERPRISE_FLEET",
                "region": ALL_REGIONS[(idx - 1) % len(ALL_REGIONS)],
                "op_type": "I",
                "op_seq": idx,
                "op_ts": _iso(base_cdc_dt + timedelta(minutes=idx)),
            }
        )
    _write_jsonl(batch_root / "customers_cdc" / "part-000.json", customers_cdc)

    sessions: list[dict[str, Any]] = []
    base_event_dt = datetime(2026, 11, 25, 10, 0, 0, tzinfo=UTC)
    for i in range(1, 2001):
        cust_id = f"CUST-{rng.randint(1, 100):03d}"
        stn_id = f"STN-{rng.randint(1, 20):03d}"
        ev_dt = base_event_dt + timedelta(minutes=rng.randint(0, 60 * 54))
        sessions.append(_make_session_row(rng, f"SESS-B1-{i:05d}", cust_id, stn_id, ev_dt))

    _write_jsonl(batch_root / "charging_sessions" / "part-000.json", sessions)

    stats = BatchStats(
        batch_id=batch_id,
        stations_rows=len(stations),
        customers_cdc_rows=len(customers_cdc),
        sessions_rows=len(sessions),
        sessions_files=1,
    )
    _write_manifest(batch_root / "manifest.json", stats)
    return stats


def generate_batch_2(landing_dir: Path, seed: int = 42) -> BatchStats:
    """Generate Batch 2: Zipfian + NULL skew, intra-batch dupes, multi-op CDC, late events."""
    rng = random.Random(seed + 1)
    batch_id = "batch_002"
    batch_root = landing_dir / batch_id

    # Stations feed receives no new static files in batch_002 (or unchanged snapshot omitted)
    stations: list[dict[str, Any]] = []

    # Multi-op CDC stream starting after op_seq 100
    base_cdc_dt = datetime(2026, 11, 28, 9, 0, 0, tzinfo=UTC)
    customers_cdc: list[dict[str, Any]] = []
    seq = 101

    # 1) New customers (I)
    for idx in range(101, 111):
        customers_cdc.append(
            {
                "customer_id": f"CUST-{idx:03d}",
                "customer_name": f"Volt User {idx:03d}",
                "account_tier": "PRO",
                "fleet_flag": False,
                "region": ALL_REGIONS[(idx - 1) % len(ALL_REGIONS)],
                "op_type": "I",
                "op_seq": seq,
                "op_ts": _iso(base_cdc_dt + timedelta(minutes=seq)),
            }
        )
        seq += 1

    # 2) Multi-transition within same batch for CUST-011 and CUST-012 (STANDARD -> PRO -> ENTERPRISE)
    for cust_num in (11, 12):
        cid = f"CUST-{cust_num:03d}"
        customers_cdc.append(
            {
                "customer_id": cid,
                "customer_name": f"Volt User {cust_num:03d}",
                "account_tier": "PRO",
                "fleet_flag": False,
                "region": "NORTH",
                "op_type": "U",
                "op_seq": seq,
                "op_ts": _iso(base_cdc_dt + timedelta(hours=1)),
            }
        )
        seq += 1
        customers_cdc.append(
            {
                "customer_id": cid,
                "customer_name": f"Fleet Migrated {cust_num:03d}",
                "account_tier": "ENTERPRISE_FLEET",
                "fleet_flag": True,
                "region": "NORTH",
                "op_type": "U",
                "op_seq": seq,
                "op_ts": _iso(base_cdc_dt + timedelta(hours=2)),
            }
        )
        seq += 1

    # 3) Single updates (U)
    for cust_num in (15, 16, 17):
        customers_cdc.append(
            {
                "customer_id": f"CUST-{cust_num:03d}",
                "customer_name": f"Volt User {cust_num:03d} Updated",
                "account_tier": "PRO",
                "fleet_flag": False,
                "region": "WEST",
                "op_type": "U",
                "op_seq": seq,
                "op_ts": _iso(base_cdc_dt + timedelta(hours=3)),
            }
        )
        seq += 1

    # 4) Soft deletes (D)
    for cust_num in (20, 21):
        customers_cdc.append(
            {
                "customer_id": f"CUST-{cust_num:03d}",
                "customer_name": f"Volt User {cust_num:03d}",
                "account_tier": "PRO",
                "fleet_flag": False,
                "region": "EAST",
                "op_type": "D",
                "op_seq": seq,
                "op_ts": _iso(base_cdc_dt + timedelta(hours=4)),
            }
        )
        seq += 1

    # 5) No-op update (identical attributes to Batch 1 for CUST-030 to test row_hash skipping)
    customers_cdc.append(
        {
            "customer_id": "CUST-030",
            "customer_name": "Volt User 030",
            "account_tier": "STANDARD",
            "fleet_flag": False,
            "region": ALL_REGIONS[(30 - 1) % len(ALL_REGIONS)],
            "op_type": "U",
            "op_seq": seq,
            "op_ts": _iso(base_cdc_dt + timedelta(hours=5)),
        }
    )

    _write_jsonl(batch_root / "customers_cdc" / "part-000.json", customers_cdc)

    # Sessions: 4,650 unique + 150 intra-batch duplicates + 200 late arrivals = 5,000 raw rows
    sessions: list[dict[str, Any]] = []
    base_b2_dt = datetime(2026, 11, 28, 10, 0, 0, tzinfo=UTC)
    hot_rows = 0
    null_rows = 0

    def _pick_skewed_customer(i: int) -> str | None:
        nonlocal hot_rows, null_rows
        bucket = i % 20  # deterministic exact 65% hot, 15% NULL, 20% tail
        if bucket < 13:  # 13/20 = 65%
            hot_rows += 1
            weights = (0.55, 0.30, 0.15)
            return rng.choices(HOT_FLEET_CUSTOMERS, weights=weights, k=1)[0]
        if bucket < 16:  # 3/20 = 15%
            null_rows += 1
            return None
        return f"CUST-{rng.randint(4, 110):03d}"

    # 4,650 current-window skewed sessions
    for i in range(1, 4651):
        cid = _pick_skewed_customer(i)
        stn_id = f"STN-{rng.randint(1, 20):03d}"
        ev_dt = base_b2_dt + timedelta(minutes=rng.randint(0, 60 * 36))
        sessions.append(_make_session_row(rng, f"SESS-B2-{i:05d}", cid, stn_id, ev_dt))

    # 200 late-arriving sessions with event_ts back on 2026-11-26 (Batch 1 window, within 72h lookback)
    # 180 brand new late sessions + 20 late corrections to existing SESS-B1-* IDs
    late_base_dt = datetime(2026, 11, 26, 14, 0, 0, tzinfo=UTC)
    for i in range(1, 181):
        cid = _pick_skewed_customer(i)
        stn_id = f"STN-{rng.randint(1, 20):03d}"
        ev_dt = late_base_dt + timedelta(minutes=rng.randint(0, 480))
        sessions.append(_make_session_row(rng, f"SESS-LATE-{i:05d}", cid, stn_id, ev_dt))

    for i in range(1, 21):
        cid = f"CUST-{rng.randint(1, 100):03d}"
        stn_id = f"STN-{rng.randint(1, 20):03d}"
        ev_dt = late_base_dt + timedelta(minutes=i * 5)
        rec = _make_session_row(rng, f"SESS-B1-{i:05d}", cid, stn_id, ev_dt)
        rec["kwh_delivered"] = round(float(rec["kwh_delivered"]) + 5.0, 3)
        rec["total_amount"] = round(rec["kwh_delivered"] * float(rec["unit_price"]), 2)
        sessions.append(rec)

    # 150 intra-batch duplicates (duplicating first 150 SESS-B2-* rows with updated kwh/ts)
    for i in range(150):
        dup = dict(sessions[i])
        dup["kwh_delivered"] = round(float(dup["kwh_delivered"]) + 1.25, 3)
        dup["total_amount"] = round(dup["kwh_delivered"] * float(dup["unit_price"]), 2)
        dup["event_ts"] = _iso(base_b2_dt + timedelta(hours=40, minutes=i))
        sessions.append(dup)

    _write_jsonl(batch_root / "charging_sessions" / "part-000.json", sessions)

    stats = BatchStats(
        batch_id=batch_id,
        stations_rows=len(stations),
        customers_cdc_rows=len(customers_cdc),
        sessions_rows=len(sessions),
        sessions_files=1,
        duplicate_session_rows=150,
        late_arrival_rows=200,
        skew_hot_key_rows=hot_rows,
        skew_null_customer_rows=null_rows,
    )
    _write_manifest(batch_root / "manifest.json", stats)
    return stats


def generate_batch_3(landing_dir: Path, seed: int = 42, small_file_parts: int = 32) -> BatchStats:
    """Generate Batch 3: Schema drift, ANSI-violating corrupt rows, and small files."""
    rng = random.Random(seed + 2)
    batch_id = "batch_003"
    batch_root = landing_dir / batch_id

    # Station upsert + 2 newly opened stations
    stations = _build_stations(21, 22)
    upgraded_stn = _build_stations(5, 5)[0]
    upgraded_stn["power_kw"] = 350
    upgraded_stn["station_name"] = "VoltStream SuperHub Denver #05"
    stations.append(upgraded_stn)
    _write_csv(
        batch_root / "stations_dim" / "stations.csv",
        ["station_id", "station_name", "city", "state", "power_kw", "operator_zone"],
        stations,
    )

    # CDC updates in Batch 3
    base_cdc_dt = datetime(2026, 11, 30, 8, 0, 0, tzinfo=UTC)
    customers_cdc = [
        {
            "customer_id": "CUST-025",
            "customer_name": "Fleet Expansion 025",
            "account_tier": "ENTERPRISE_FLEET",
            "fleet_flag": True,
            "region": "WEST",
            "op_type": "U",
            "op_seq": 301,
            "op_ts": _iso(base_cdc_dt),
        },
        {
            "customer_id": "CUST-111",
            "customer_name": "Volt User 111",
            "account_tier": "STANDARD",
            "fleet_flag": False,
            "region": "SOUTH",
            "op_type": "I",
            "op_seq": 302,
            "op_ts": _iso(base_cdc_dt + timedelta(minutes=10)),
        },
    ]
    _write_jsonl(batch_root / "customers_cdc" / "part-000.json", customers_cdc)

    # Valid drifted rows (1,440) + 60 explicitly corrupt rows across failure classes = 1,500
    sessions: list[dict[str, Any]] = []
    base_b3_dt = datetime(2026, 11, 30, 6, 0, 0, tzinfo=UTC)
    for i in range(1, 1441):
        cid = rng.choice(HOT_FLEET_CUSTOMERS) if i % 5 < 3 else f"CUST-{rng.randint(4, 111):03d}"
        stn_id = f"STN-{rng.randint(1, 22):03d}"
        ev_dt = base_b3_dt + timedelta(minutes=rng.randint(0, 60 * 18))
        sessions.append(_make_session_row(rng, f"SESS-B3-{i:05d}", cid, stn_id, ev_dt, include_drift=True))

    corrupt_rows: list[dict[str, Any]] = []
    for k in range(1, 13):  # 12 ANSI kwh cast errors
        row = _make_session_row(rng, f"SESS-BAD-KWH-{k:03d}", "CUST-001", "STN-001", base_b3_dt, include_drift=True)
        row["kwh_delivered"] = "NaN_CORRUPT"
        corrupt_rows.append(row)

    for k in range(1, 13):  # 12 ANSI total_amount / unit_price cast errors
        row = _make_session_row(rng, f"SESS-BAD-AMT-{k:03d}", "CUST-002", "STN-002", base_b3_dt, include_drift=True)
        row["total_amount"] = "$INVALID_AMT"
        corrupt_rows.append(row)

    for k in range(1, 13):  # 12 ANSI event_ts cast errors
        row = _make_session_row(rng, f"SESS-BAD-TS-{k:03d}", "CUST-003", "STN-003", base_b3_dt, include_drift=True)
        row["event_ts"] = "2026-99-99T99:00:00Z"
        corrupt_rows.append(row)

    for k in range(1, 13):  # 12 negative/zero domain errors
        row = _make_session_row(rng, f"SESS-NEG-{k:03d}", "CUST-010", "STN-004", base_b3_dt, include_drift=True)
        row["kwh_delivered"] = -15.5
        row["total_amount"] = -7.25
        corrupt_rows.append(row)

    for k in range(1, 7):  # 6 missing PK rows
        row = _make_session_row(rng, f"TMP-{k}", "CUST-015", "STN-005", base_b3_dt, include_drift=True)
        row["session_id"] = None
        corrupt_rows.append(row)

    for k in range(1, 7):  # 6 missing station_id rows
        row = _make_session_row(rng, f"SESS-NO-STN-{k:03d}", "CUST-016", "STN-006", base_b3_dt, include_drift=True)
        row["station_id"] = None
        corrupt_rows.append(row)

    sessions.extend(corrupt_rows)

    # Fragment across `small_file_parts` small JSON files to simulate small-file problem
    part_dir = batch_root / "charging_sessions"
    chunks: list[list[dict[str, Any]]] = [[] for _ in range(small_file_parts)]
    for idx, row in enumerate(sessions):
        chunks[idx % small_file_parts].append(row)
    for part_idx, chunk in enumerate(chunks):
        _write_jsonl(part_dir / f"part-{part_idx:03d}.json", chunk)

    stats = BatchStats(
        batch_id=batch_id,
        stations_rows=len(stations),
        customers_cdc_rows=len(customers_cdc),
        sessions_rows=len(sessions),
        sessions_files=small_file_parts,
        corrupt_rows=len(corrupt_rows),
        schema_drift_columns=["promo_code", "grid_carbon_g_per_kwh"],
    )
    _write_manifest(batch_root / "manifest.json", stats)
    return stats


def _write_manifest(path: Path, stats: BatchStats) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(asdict(stats), indent=2), encoding="utf-8")


def generate_all_batches(
    landing_dir: Path,
    seed: int = 42,
    small_file_parts: int = 32,
) -> list[BatchStats]:
    """Generate Batches 1, 2, and 3 deterministically into `landing_dir`."""
    landing_dir.mkdir(parents=True, exist_ok=True)
    return [
        generate_batch_1(landing_dir, seed=seed),
        generate_batch_2(landing_dir, seed=seed),
        generate_batch_3(landing_dir, seed=seed, small_file_parts=small_file_parts),
    ]
