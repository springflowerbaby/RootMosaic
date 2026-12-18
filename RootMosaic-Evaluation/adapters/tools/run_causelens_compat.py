from __future__ import annotations

import argparse
import runpy
import sys
from pathlib import Path

import torch  # Load the working runtime before adding the legacy dependency path.


def main() -> None:
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--causelens-root", required=True)
    parser.add_argument("--legacy-site-packages", required=True)
    args, remaining = parser.parse_known_args()

    root = Path(args.causelens_root).resolve()
    entrypoint = next((path for path in (root / "RCA" / "main.py", root / "main.py") if path.exists()), None)
    if entrypoint is None:
        raise FileNotFoundError(f"CauseLens main.py not found under {root}")

    sys.path.insert(0, str(entrypoint.parent))
    sys.path.append(str(Path(args.legacy_site_packages).resolve()))
    sys.argv = [str(entrypoint), *remaining]
    runpy.run_path(str(entrypoint), run_name="__main__")


if __name__ == "__main__":
    main()
