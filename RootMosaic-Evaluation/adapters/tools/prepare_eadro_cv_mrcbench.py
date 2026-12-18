from __future__ import annotations

import argparse
from collections import defaultdict
import json
import math
import pickle
import random
import re
import subprocess
from pathlib import Path

from prepare_eadro_mrcbench import DEFAULT_METRICS, build_chunk, split_metric_key
from mrcbench_common import canonical_service, discover_cases, observed_service, parse_time_to_seconds


def load_selected_metric_series(case, metrics: list[str]) -> dict[str, list[list[float]]]:
    path = case.case_dir / "raw" / "metrics" / "metrics_v2.jsonl"
    markers = tuple(f'"metric":"{metric}"' for metric in metrics)
    buckets: dict[tuple[str, str, int], list[float]] = defaultdict(list)
    command = ["rg", "--no-line-number", "--fixed-strings"]
    for marker in markers:
        command.extend(["-e", marker])
    command.append(str(path))
    process = subprocess.Popen(command, stdout=subprocess.PIPE, text=True, encoding="utf-8")
    assert process.stdout is not None
    try:
        for line in process.stdout:
            row = json.loads(line)
            service = canonical_service(observed_service(row))
            metric = str(row.get("metric") or "value").strip()
            try:
                value = float(row["value"])
                timestamp = parse_time_to_seconds(str(row["timestamp"]))
            except (KeyError, TypeError, ValueError):
                continue
            if not service or not math.isfinite(value):
                continue
            buckets[(service, metric, timestamp)].append(value)
    finally:
        process.stdout.close()
        return_code = process.wait()
    if return_code not in (0, 1):
        raise subprocess.CalledProcessError(return_code, command)

    series: dict[str, list[list[float]]] = defaultdict(list)
    for (service, metric, timestamp), values in sorted(buckets.items()):
        series[f"{service}__{metric}"].append([timestamp, sum(values) / len(values)])
    return dict(series)


def scenario_group_id(sample_id: str) -> str:
    return re.sub(r"-k8s-v\d+-formal-r\d+-\d{14}$", "", sample_id)


def assign_stratified_folds(cases, folds: int, seed: int, group_by_scenario: bool) -> dict[str, int]:
    grouped: dict[int, list] = {}
    for case in cases:
        grouped.setdefault(case.root_count, []).append(case)

    rng = random.Random(seed)
    assignment: dict[str, int] = {}
    for root_count, group in grouped.items():
        if not group_by_scenario:
            rng.shuffle(group)
            for idx, case in enumerate(group):
                assignment[case.sample_id] = idx % folds
            continue

        scenario_groups: dict[str, list] = {}
        for case in group:
            scenario_groups.setdefault(scenario_group_id(case.sample_id), []).append(case)
        group_items = sorted(scenario_groups.items(), key=lambda item: item[0])
        rng.shuffle(group_items)
        fold_sizes = [0 for _ in range(folds)]
        for _, scenario_cases in group_items:
            fold = min(range(folds), key=lambda idx: fold_sizes[idx])
            for case in scenario_cases:
                assignment[case.sample_id] = fold
            fold_sizes[fold] += len(scenario_cases)
    return assignment


def main() -> None:
    raise RuntimeError("Retired Eadro path: proxy modalities / unverified provenance. Use python -m multirca_bench.baselines.eadro.runner; see docs/eadro-correction.md.")
    parser = argparse.ArgumentParser(description="Prepare stratified K-fold MRCBench chunks for original Eadro.")
    parser.add_argument("--mrcbench-root", default="MRCBench/Recshop")
    parser.add_argument("--eadro-root", default="Eadro-main")
    parser.add_argument("--output-prefix", default="MRCBENCH_RQ2_CV")
    parser.add_argument("--folds", type=int, default=5)
    parser.add_argument("--min-roots", type=int, default=1)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--group-by-scenario", action="store_true")
    parser.add_argument("--fold-sample-ids-dir", type=Path, default=None)
    parser.add_argument("--target-len", type=int, default=None)
    parser.add_argument("--metrics", nargs="*", default=DEFAULT_METRICS)
    args = parser.parse_args()

    cases = discover_cases(Path(args.mrcbench_root), min_roots=args.min_roots)
    if not cases:
        raise RuntimeError("No MRCBench cases found.")

    # Metrics files are large; persist each selected series so interrupted runs can resume.
    cache_dir = Path(args.eadro_root) / "chunks" / f".{args.output_prefix}_series_cache"
    cache_dir.mkdir(parents=True, exist_ok=True)
    series_cache = {}
    for index, case in enumerate(cases, start=1):
        cache_path = cache_dir / f"{case.sample_id}.pkl"
        if cache_path.exists():
            with cache_path.open("rb") as fr:
                series_cache[case.sample_id] = pickle.load(fr)
        else:
            series_cache[case.sample_id] = load_selected_metric_series(case, args.metrics)
            with cache_path.open("wb") as fw:
                pickle.dump(series_cache[case.sample_id], fw)
        if index % 10 == 0 or index == len(cases):
            print(f"[prepare {index}/{len(cases)}] {case.sample_id}", flush=True)

    services = sorted(
        {
            canonical_service(service)
            for case in cases
            for key in series_cache[case.sample_id].keys()
            for service in [split_metric_key(key)[0]]
        }
    )

    if args.target_len is not None:
        target_len = int(args.target_len)
    else:
        lengths = []
        for case in cases:
            series = series_cache[case.sample_id]
            cur = [len(values) for key, values in series.items() if split_metric_key(key)[1] in args.metrics]
            if cur:
                lengths.append(max(cur))
        target_len = max(2, min(max(lengths) if lengths else 2, 240))

    chunks = {}
    for case in cases:
        original_loader = build_chunk.__globals__["load_service_metric_series"]
        try:
            build_chunk.__globals__["load_service_metric_series"] = lambda _case, _series=series_cache[case.sample_id]: _series
            chunks[case.sample_id] = build_chunk(case, services, args.metrics, target_len)
        finally:
            build_chunk.__globals__["load_service_metric_series"] = original_loader
    if args.fold_sample_ids_dir is None:
        assignment = assign_stratified_folds(cases, args.folds, args.seed, args.group_by_scenario)
    else:
        assignment = {}
        for fold in range(args.folds):
            sample_ids = json.loads((args.fold_sample_ids_dir / f"F{fold}.json").read_text(encoding="utf-8"))
            for sample_id in sample_ids:
                if sample_id in assignment:
                    raise ValueError(f"Sample assigned to multiple folds: {sample_id}")
                assignment[str(sample_id)] = fold
        case_ids = {case.sample_id for case in cases}
        if set(assignment) != case_ids:
            missing = sorted(case_ids - set(assignment))
            extra = sorted(set(assignment) - case_ids)
            raise ValueError(f"Fold sample IDs do not match cases: missing={missing[:5]} extra={extra[:5]}")

    edges = [list(range(len(services))), list(range(len(services)))]
    base_metadata = {
        "node_num": len(services),
        "metric_num": len(args.metrics),
        "chunk_lenth": int(target_len),
        "chunk_num": len(chunks),
        "edges": edges,
        "edge_source": "self_loop_service_graph",
        "event_num": 1,
        "services": services,
        "metrics": args.metrics,
        "truth_by_scenario": {case.sample_id: list(case.root_services) for case in cases},
        "folds": args.folds,
        "fold_seed": args.seed,
        "group_by_scenario": bool(args.group_by_scenario),
        "scenario_group_by_sample": {case.sample_id: scenario_group_id(case.sample_id) for case in cases},
        "fold_assignment": assignment,
    }

    chunks_root = Path(args.eadro_root) / "chunks"
    manifest = {"datasets": [], "folds": args.folds}

    for fold in range(args.folds):
        name = f"{args.output_prefix}_F{fold}"
        out_dir = chunks_root / name
        out_dir.mkdir(parents=True, exist_ok=True)

        test_ids = {sample_id for sample_id, assigned in assignment.items() if assigned == fold}
        train_chunks = {sample_id: chunk for sample_id, chunk in chunks.items() if sample_id not in test_ids}
        test_chunks = {sample_id: chunk for sample_id, chunk in chunks.items() if sample_id in test_ids}

        with (out_dir / "chunk_train.pkl").open("wb") as fw:
            pickle.dump(train_chunks, fw)
        with (out_dir / "chunk_test.pkl").open("wb") as fw:
            pickle.dump(test_chunks, fw)

        metadata = dict(base_metadata)
        metadata.update(
            {
                "dataset": name,
                "fold": fold,
                "train_chunks": len(train_chunks),
                "test_chunks": len(test_chunks),
                "test_sample_ids": sorted(test_ids),
            }
        )
        (out_dir / "metadata.json").write_text(json.dumps(metadata, ensure_ascii=False, indent=2), encoding="utf-8")
        manifest["datasets"].append(
            {
                "fold": fold,
                "dataset": name,
                "train_chunks": len(train_chunks),
                "test_chunks": len(test_chunks),
            }
        )

    manifest_path = chunks_root / f"{args.output_prefix}_manifest.json"
    manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"output_prefix": args.output_prefix, "cases": len(cases), **manifest}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
