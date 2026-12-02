"""Optional Google Drive & Databricks Unity Catalog Volume staging bridge.

Primary local runs read directly from `data/landing/`. Use this helper when you want
to mirror raw batches to/from a Google Drive Desktop folder (`G:\\My Drive\\...`),
download a shared Drive archive, or print exact Databricks UC Volume staging commands.
"""

from __future__ import annotations

import argparse
import shutil
import sys
from pathlib import Path

from voltstream.config import get_config


def sync_directories(src: Path, dst: Path, dry_run: bool = False) -> list[tuple[Path, Path]]:
    """Copy missing or updated files from `src` to `dst`, preserving relative structure."""
    if not src.exists():
        raise FileNotFoundError(f"Source directory does not exist: {src}")

    copied: list[tuple[Path, Path]] = []
    for item in sorted(src.rglob("*")):
        if not item.is_file():
            continue
        rel = item.relative_to(src)
        target = dst / rel
        needs_copy = (
            not target.exists()
            or item.stat().st_size != target.stat().st_size
            or item.stat().st_mtime > target.stat().st_mtime + 1.0
        )
        if needs_copy:
            copied.append((item, target))
            if not dry_run:
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(item, target)
    return copied


def print_uc_volume_instructions(landing_dir: Path, uc_raw_volume: str) -> None:
    """Print Catalog UI and Databricks CLI instructions for staging into a UC Volume."""
    print("\n=== Databricks Free Edition Unity Catalog Volume Staging ===")
    print(f"Local Raw Landing : {landing_dir.resolve()}")
    print(f"Target UC Volume  : {uc_raw_volume}")
    print("\nOption A — Catalog Explorer UI (recommended on Free Edition, <= 5 GB/file):")
    print("  1. Open Catalog -> workspace -> default -> Volumes -> raw_landing")
    print("  2. Upload folders `batch_001`, `batch_002`, `batch_003` from:")
    print(f"     {landing_dir.resolve()}")
    print("\nOption B — Databricks CLI (if PAT/OAuth auth is enabled in your workspace):")
    for batch in ("batch_001", "batch_002", "batch_003"):
        src = (landing_dir / batch).resolve()
        dst = f"dbfs:{uc_raw_volume.rstrip('/')}/{batch}"
        print(f'  databricks fs cp -r "{src}" "{dst}"')


def main() -> None:
    cfg = get_config()
    parser = argparse.ArgumentParser(
        description="Optional sync between local data/landing/, Google Drive Desktop, and Databricks UC Volumes."
    )
    parser.add_argument(
        "--direction",
        choices=("push", "pull", "uc-guide"),
        default="uc-guide",
        help="push = local -> Drive, pull = Drive -> local, uc-guide = print Databricks UC staging steps.",
    )
    parser.add_argument(
        "--drive-dir",
        type=str,
        default=cfg.gdrive_sync_dir,
        help="Path to Google Drive Desktop folder (overrides GDRIVE_SYNC_DIR).",
    )
    parser.add_argument(
        "--local-dir",
        type=Path,
        default=cfg.raw_landing_dir,
        help="Local raw landing folder (defaults to RAW_LANDING_DIR).",
    )
    parser.add_argument("--dry-run", action="store_true", help="Show files that would sync without copying.")
    args = parser.parse_args()

    if args.direction == "uc-guide":
        print_uc_volume_instructions(args.local_dir, cfg.uc_raw_volume)
        return

    if not args.drive_dir:
        print(
            "[INFO] GDRIVE_SYNC_DIR is not set (local-first mode active). "
            "Pass --drive-dir \"G:\\My Drive\\voltstream_raw\" or set GDRIVE_SYNC_DIR in .env to sync.",
            file=sys.stdout,
        )
        print_uc_volume_instructions(args.local_dir, cfg.uc_raw_volume)
        return

    drive_path = Path(args.drive_dir)
    src, dst = (args.local_dir, drive_path) if args.direction == "push" else (drive_path, args.local_dir)
    copied = sync_directories(src, dst, dry_run=args.dry_run)
    action = "Would copy" if args.dry_run else "Copied"
    print(f"{action} {len(copied)} file(s): {src} -> {dst}")


if __name__ == "__main__":
    main()
