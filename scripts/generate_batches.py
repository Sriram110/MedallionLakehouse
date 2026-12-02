"""CLI to generate Batches 1-3 synthetic landing datasets into data/landing/."""

from __future__ import annotations

import argparse
import json
from dataclasses import asdict
from pathlib import Path

from voltstream.config import get_config
from voltstream.generator.synthetic_chaos import generate_all_batches


def main() -> None:
    cfg = get_config()
    parser = argparse.ArgumentParser(
        description="Generate deterministic Batches 1-3 for VoltStream Medallion Lakehouse."
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=cfg.raw_landing_dir,
        help="Target landing directory (defaults to RAW_LANDING_DIR from config).",
    )
    parser.add_argument("--seed", type=int, default=42, help="Deterministic RNG seed.")
    parser.add_argument(
        "--small-file-parts",
        type=int,
        default=cfg.small_file_target_partitions,
        help="Number of fragmented part files to emit in Batch 3.",
    )
    args = parser.parse_args()

    stats = generate_all_batches(
        landing_dir=args.output_dir,
        seed=args.seed,
        small_file_parts=args.small_file_parts,
    )
    summary = [asdict(s) for s in stats]
    print(json.dumps({"landing_dir": str(args.output_dir.resolve()), "batches": summary}, indent=2))


if __name__ == "__main__":
    main()
