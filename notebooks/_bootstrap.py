"""Common Databricks Git-Folder bootstrapper for VoltStream Serverless notebooks."""

from __future__ import annotations

import sys
from pathlib import Path


def ensure_repo_src_on_path() -> Path:
    """Add repository `src/` directory to sys.path when running from Databricks Git Folders."""
    current = Path.cwd().resolve()
    for candidate in (current, *current.parents):
        src_dir = candidate / "src"
        if (src_dir / "voltstream").exists():
            src_str = str(src_dir)
            if src_str not in sys.path:
                sys.path.insert(0, src_str)
            return candidate
    raise RuntimeError("Could not locate `src/voltstream` from current Databricks workspace path.")
