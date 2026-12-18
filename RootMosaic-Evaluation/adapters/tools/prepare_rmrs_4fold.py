from __future__ import annotations

import argparse
import json
import re
from collections import defaultdict
from pathlib import Path

from mrcbench_common import discover_cases


SCENARIO_RE = re.compile(r"m1-(?P<scenario>[dst]\d+)-")


def scenario_key(sample_id: str) -> str:
    match = SCENARIO_RE.search(sample_id)
    if not match:
        raise ValueError("Cannot infer scenario from sample id: %s" % sample_id)
    return match.group("scenario").upper()


def main() -> None:
    parser = argparse.ArgumentParser(description="Prepare scenario-grouped RM-RS folds for baseline reruns.")
    parser.add_argument("--dataset-root", required=True)
    parser.add_argument("--output-root", required=True)
    parser.add_argument("--folds", type=int, default=4)
    args = parser.parse_args()

    dataset_root = Path(args.dataset_root).resolve()
    output_root = Path(args.output_root).resolve()
    cases = discover_cases(dataset_root, min_roots=1)
    if not cases:
        raise RuntimeError("No RM-RS cases found")

    by_scenario = defaultdict(list)
    for case in cases:
        by_scenario[scenario_key(case.sample_id)].append(case.sample_id)

    scenarios = sorted(by_scenario)
    fold_scenarios = [[] for _ in range(args.folds)]
    for index, scenario in enumerate(scenarios):
        fold_scenarios[index % args.folds].append(scenario)

    all_ids = set(case.sample_id for case in cases)
    output_root.mkdir(parents=True, exist_ok=True)
    manifest_folds = []
    for fold_index, test_scenarios in enumerate(fold_scenarios):
        test_ids = sorted(item for scenario in test_scenarios for item in by_scenario[scenario])
        train_ids = sorted(all_ids.difference(test_ids))
        fold_dir = output_root / ("F%d" % fold_index)
        fold_dir.mkdir(parents=True, exist_ok=True)
        metadata = {
            "dataset": "RM-RS",
            "fold": fold_index,
            "dataset_root": str(dataset_root),
            "scenario_grouping": "sample id m1-[d|s|t]NN; all five replicates stay together",
            "test_scenario_ids": test_scenarios,
            "test_sample_ids": test_ids,
            "train_scenario_ids": [item for item in scenarios if item not in test_scenarios],
            "train_sample_ids": train_ids,
        }
        (fold_dir / "metadata.json").write_text(json.dumps(metadata, indent=2), encoding="utf-8")
        (fold_dir / "test_sample_ids.json").write_text(json.dumps(test_ids, indent=2), encoding="utf-8")
        manifest_folds.append({"fold": fold_index, **metadata})

    manifest = {
        "schema_version": "rootmosaic-rmrs-fold-manifest.v1",
        "dataset": "RM-RS",
        "dataset_root": str(dataset_root),
        "sample_count": len(cases),
        "scenario_count": len(scenarios),
        "fold_count": args.folds,
        "grouping_policy": "scenario-level; all five replicates remain in the same fold",
        "folds": manifest_folds,
    }
    (output_root / "fold_manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print(json.dumps({"sample_count": len(cases), "scenario_count": len(scenarios), "fold_sizes": [len(item["test_sample_ids"]) for item in manifest_folds], "output_root": str(output_root)}, indent=2))


if __name__ == "__main__":
    main()
