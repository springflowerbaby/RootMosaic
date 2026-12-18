from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import time
import traceback
from pathlib import Path

for _variable in ("OMP_NUM_THREADS", "MKL_NUM_THREADS", "OPENBLAS_NUM_THREADS", "NUMEXPR_NUM_THREADS"):
    os.environ[_variable] = "1"
os.environ.setdefault("MPLBACKEND", "Agg")

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
from mrcbench_common import (  # noqa: E402
    case_inject_time,
    canonical_service,
    discover_cases,
    filter_cases_by_sample_ids,
    load_sample_ids,
    score_ranking,
    unique_ranked_services,
    write_csv,
    write_json,
    load_service_metric_series,
)


def split_metric_key(key: str) -> tuple[str, str]:
    return key.split("__", 1) if "__" in key else (key, "value")


def build_matrix(case, services: list[str]) -> tuple[np.ndarray, list[int]]:
    series = load_service_metric_series(case)
    per_service: dict[str, list[tuple[int, float]]] = {}
    for key, values in series.items():
        service, metric = split_metric_key(key)
        if metric not in {"request_duration_ms", "http_server_mean_latency_ms", "http_server_p95_ms", "request_success"}:
            continue
        service = canonical_service(service)
        if service not in services or not values:
            continue
        # Prefer latency, with success as a fallback for services without latency.
        current = per_service.get(service)
        if current is None or metric != "request_success":
            per_service[service] = [(int(ts), float(value)) for ts, value in values]

    timestamps = sorted({ts for values in per_service.values() for ts, _ in values})
    if len(timestamps) < 12:
        raise ValueError(f"too few metric timestamps ({len(timestamps)})")
    matrix = np.zeros((len(timestamps), len(services)), dtype=float)
    x = np.asarray(timestamps, dtype=float)
    for col, service in enumerate(services):
        values = per_service.get(service)
        if not values:
            continue
        sx = np.asarray([item[0] for item in values], dtype=float)
        sy = np.asarray([item[1] for item in values], dtype=float)
        matrix[:, col] = np.interp(x, sx, sy)
    matrix = np.nan_to_num(matrix, nan=0.0, posinf=0.0, neginf=0.0)
    mean = matrix.mean(axis=0)
    std = matrix.std(axis=0)
    matrix = (matrix - mean) / np.where(std > 1e-8, std, 1.0)
    return matrix, timestamps


def run_case(case, dycause_root: Path, max_workers: int = 1) -> dict:
    start = time.time()
    result = {
        "sample_id": case.sample_id,
        "truth_services": list(case.root_services),
        "ranking": [],
        "error": "",
        "elapsed_sec": 0.0,
    }
    try:
        sys.path.insert(0, str(dycause_root))
        import main_dycause as original  # type: ignore

        services = sorted(
            {
                canonical_service(split_metric_key(key)[0])
                for key in load_service_metric_series(case)
                if split_metric_key(key)[1] in {"request_duration_ms", "http_server_mean_latency_ms", "http_server_p95_ms", "request_success"}
            }
        )
        matrix, timestamps = build_matrix(case, services)
        inject = case_inject_time(case)
        start_idx = min(range(len(timestamps)), key=lambda idx: abs(timestamps[idx] - inject))
        frontend_service = next((name for name in ("traffic", "frontend", "gateway") if name in services), services[0])
        frontend = services.index(frontend_service) + 1
        # Upstream caches do not fingerprint their input. Isolate this repaired
        # run by exact matrix, ordering, timestamps, runtime and source contents.
        digest = hashlib.sha256(matrix.tobytes())
        digest.update(json.dumps([services, timestamps, str(matrix.dtype), matrix.shape,
                                  sys.version, np.__version__, "serial-inference-v1"]).encode())
        for source in [Path(__file__), *sorted(dycause_root.glob("*.py")),
                       *sorted((dycause_root / "dycause_lib").glob("*.py"))]:
            digest.update(source.read_bytes())
        fingerprint = digest.hexdigest()
        result.update(input_fingerprint=fingerprint, candidates=services,
                      frontend_service=frontend_service, matrix_shape=list(matrix.shape),
                      max_workers=max_workers, internal_evaluation=False)
        captured: list[list[list[float]]] = []
        real_analyze = original.analyze_root

        def capture(*args, **kwargs):
            ranked, graph = real_analyze(*args, **kwargs)
            captured.append(ranked)
            return ranked, graph

        original.analyze_root = capture
        try:
            original.test_dycause(
                data_source=f"mrcbench_serial_{case.sample_id}_{fingerprint[:16]}",
                data=matrix,
                data_head=services,
                start_time=start_idx,
                before_length=min(100, start_idx),
                after_length=min(100, max(1, len(timestamps) - start_idx - 1)),
                step=20,
                lag=5,
                frontend=frontend,
                true_root_cause=[],
                testrun_round=1,
                topk_path=60,
                num_sel_node=1,
                mean_method="arithmetic",
                plot_figures=False,
                verbose=0,
                max_workers=max_workers,
                evaluate_metrics=False,
                disable_print=True,
            )
        finally:
            original.analyze_root = real_analyze
        if not captured:
            raise RuntimeError("DyCause returned without invoking the ranking function")
        ranked = captured[-1]
        result["ranking"] = [
            {"candidate": services[int(node) - 1], "score": float(score), "rank": idx + 1}
            for idx, (node, score) in enumerate(ranked)
            if 0 < int(node) <= len(services)
        ]
    except Exception as exc:  # Keep one row per requested sample.
        result["error"] = f"{type(exc).__name__}: {exc}"
        result["traceback"] = traceback.format_exc()
    result["elapsed_sec"] = round(time.time() - start, 6)
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description="Run original DyCause on RM-RS cases via in-memory raw metrics.")
    parser.add_argument("--dataset-root", required=True)
    parser.add_argument("--include-sample-ids", required=True)
    parser.add_argument("--output-dir", required=True)
    parser.add_argument("--dycause-root", required=True)
    parser.add_argument("--max-cases", type=int, default=None)
    args = parser.parse_args()

    cases = discover_cases(Path(args.dataset_root), min_roots=1)
    ids = load_sample_ids(Path(args.include_sample_ids))
    cases = filter_cases_by_sample_ids(cases, ids)
    if args.max_cases is not None:
        cases = cases[: args.max_cases]
    out = Path(args.output_dir)
    out.mkdir(parents=True, exist_ok=True)
    predictions = []
    rows = []
    for idx, case in enumerate(cases, 1):
        print(f"[dycause {idx}/{len(cases)}] start {case.sample_id}", flush=True)
        pred = run_case(case, Path(args.dycause_root))
        predictions.append(pred)
        ranked = unique_ranked_services(item["candidate"] for item in pred["ranking"])
        scores = score_ranking(ranked, case.root_services, (1, 3, 5))
        rows.append({
            "sample_id": case.sample_id,
            "root_count": case.root_count,
            "truth_services": "|".join(case.root_services),
            "pred_services": "|".join(ranked),
            "ranking": json.dumps(pred["ranking"], ensure_ascii=False),
            **scores,
            "error": pred["error"],
            "elapsed_sec": pred["elapsed_sec"],
            "fault_category": case.category,
            "composition_type": case.composition,
            "interaction_pattern": case.interaction,
            "answer_type": case.answer_type,
            "path_relation": case.path_relation,
        })
        write_json(out / "predictions.partial.json", predictions)
        print(f"[dycause {idx}/{len(cases)}] done top={'|'.join(ranked[:5])} error={pred['error']}", flush=True)
    write_json(out / "predictions.json", predictions)
    write_csv(out / "per_case.csv", rows)
    write_json(out / "summary.json", {"method": "dycause", "cases": len(rows), "errors": sum(bool(row["error"]) for row in rows), "implementation": "original DyCause main_dycause.py"})


if __name__ == "__main__":
    main()
