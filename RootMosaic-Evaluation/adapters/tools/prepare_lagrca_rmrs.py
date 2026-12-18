from __future__ import annotations

import argparse
import json
import pickle
from pathlib import Path

from mrcbench_common import canonical_service, discover_cases
from prepare_eadro_cv_mrcbench import load_selected_metric_series, split_metric_key
from prepare_eadro_mrcbench import DEFAULT_METRICS, build_chunk


def main() -> None:
    parser = argparse.ArgumentParser(description="Prepare original LagRCA chunks for RM-RS.")
    parser.add_argument("--mrcbench-root", required=True)
    parser.add_argument("--fold-dir", required=True)
    parser.add_argument("--output-root", required=True)
    parser.add_argument("--target-len", type=int, default=240)
    args = parser.parse_args()

    root = Path(args.mrcbench_root)
    fold_dir = Path(args.fold_dir)
    output_root = Path(args.output_root)
    cases = discover_cases(root, min_roots=1)
    if not cases:
        raise RuntimeError(f"No cases found under {root}")
    fold_ids = {
        fold: set(json.loads((fold_dir / f"F{fold}" / "test_sample_ids.json").read_text(encoding="utf-8")))
        for fold in range(4)
    }
    all_ids = set().union(*fold_ids.values())
    case_ids = {case.sample_id for case in cases}
    if case_ids != all_ids:
        raise RuntimeError(f"Fold IDs do not match cases: missing={sorted(case_ids - all_ids)[:3]} extra={sorted(all_ids - case_ids)[:3]}")

    cache_dir = output_root / ".rmrs_series_cache"
    cache_dir.mkdir(parents=True, exist_ok=True)
    series_by_id = {}
    for idx, case in enumerate(cases, 1):
        cache = cache_dir / f"{case.sample_id}.pkl"
        if cache.exists():
            series = pickle.loads(cache.read_bytes())
        else:
            series = load_selected_metric_series(case, DEFAULT_METRICS)
            cache.write_bytes(pickle.dumps(series))
        series_by_id[case.sample_id] = series
        if idx % 10 == 0 or idx == len(cases):
            print(f"[series {idx}/{len(cases)}] {case.sample_id}", flush=True)

    services = sorted({
        canonical_service(split_metric_key(key)[0])
        for series in series_by_id.values()
        for key in series
    })
    chunks = {}
    original_loader = build_chunk.__globals__["load_service_metric_series"]
    try:
        for idx, case in enumerate(cases, 1):
            series = series_by_id[case.sample_id]
            build_chunk.__globals__["load_service_metric_series"] = lambda _case, _series=series: _series
            chunks[case.sample_id] = build_chunk(case, services, DEFAULT_METRICS, args.target_len)
            if idx % 10 == 0 or idx == len(cases):
                print(f"[chunks {idx}/{len(cases)}] {case.sample_id}", flush=True)
    finally:
        build_chunk.__globals__["load_service_metric_series"] = original_loader

    for fold in range(4):
        test_ids = fold_ids[fold]
        train = {sample_id: chunk for sample_id, chunk in chunks.items() if sample_id not in test_ids}
        test = {sample_id: chunk for sample_id, chunk in chunks.items() if sample_id in test_ids}
        out = output_root / f"MRCBENCH_RMRS_LAGRCA_F{fold}"
        out.mkdir(parents=True, exist_ok=True)
        (out / "chunk_train.pkl").write_bytes(pickle.dumps(train))
        (out / "chunk_test.pkl").write_bytes(pickle.dumps(test))
        metadata = {
            "dataset": out.name,
            "fold": fold,
            "node_num": len(services),
            "metric_num": len(DEFAULT_METRICS),
            "chunk_lenth": args.target_len,
            "chunk_num": len(chunks),
            "edges": [list(range(len(services))), list(range(len(services)))],
            "edge_source": "self_loop_service_graph",
            "event_num": 1,
            "services": services,
            "metrics": DEFAULT_METRICS,
            "train_chunks": len(train),
            "test_chunks": len(test),
            "test_sample_ids": sorted(test_ids),
            "truth_by_scenario": {case.sample_id: list(case.root_services) for case in cases},
        }
        (out / "metadata.json").write_text(json.dumps(metadata, ensure_ascii=False, indent=2), encoding="utf-8")
        print(json.dumps({"fold": fold, "train_chunks": len(train), "test_chunks": len(test), "output": str(out)}), flush=True)


if __name__ == "__main__":
    main()
