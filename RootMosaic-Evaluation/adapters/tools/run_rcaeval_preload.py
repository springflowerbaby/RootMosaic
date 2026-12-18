from __future__ import annotations

import runpy
import sys
from pathlib import Path

import matplotlib.pyplot  # noqa: F401


if len(sys.argv) < 2:
    raise SystemExit("usage: run_rcaeval_preload.py SCRIPT [ARGS ...]")

script = sys.argv[1]
sys.argv = sys.argv[1:]
sys.path.insert(0, str(Path(script).resolve().parent))
runpy.run_path(script, run_name="__main__")
