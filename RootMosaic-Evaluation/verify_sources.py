"""Compare external source files with the recorded local Python snapshot."""
import argparse
import csv
import hashlib
import json
from pathlib import Path

CONFIG = Path(__file__).resolve().parent / "config"


def verify(name, checkout):
    # The original inventory retained the outer archive folder for DiagFusion.
    source = "CauseLens_RCA" if name == "CauseLens" else name
    prefix = Path("DiagFusion-master") if source == "DiagFusion" else Path(".")
    with (CONFIG / "upstream_files.csv").open(encoding="utf-8", newline="") as stream:
        rows = [row for row in csv.DictReader(stream) if row["source"] == source]
    if not rows:
        raise ValueError("No inventory available")
    errors = []
    for row in rows:
        rel = Path(row["file"]).relative_to(prefix)
        path = checkout / rel
        if not path.is_file():
            errors.append(f"Missing {rel}")
        elif hashlib.sha256(path.read_bytes().replace(b"\r\n", b"\n")).hexdigest() != row["sha256_lf"]:
            errors.append(f"Changed {rel}")
    print(f"{name} | {len(rows)-len(errors)} of {len(rows)} recorded Python files match")
    for error in errors:
        print(error)
    return not errors


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("name", choices=sorted(json.loads((CONFIG / "sources.json").read_text(encoding="utf-8"))))
    parser.add_argument("checkout", type=Path, help="Checkout root after applying the relevant source patch")
    args = parser.parse_args()
    raise SystemExit(0 if verify(args.name, args.checkout) else 1)
