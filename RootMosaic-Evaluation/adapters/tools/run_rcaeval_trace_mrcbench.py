from __future__ import annotations

import argparse
import importlib
import json
import sys
import time
from pathlib import Path
from typing import Any, Callable

import pandas as pd

from mrcbench_common import (
    canonical_service,
    case_inject_time,
    discover_cases,
    filter_cases_by_sample_ids,
    load_sample_ids,
    parse_time_to_seconds,
    score_ranking,
    summarize,
    summarize_by_group,
    unique_ranked_services,
    write_csv,
    write_json,
)


def parse_k_values(text: str) -> list[int]:
    return [int(part.strip()) for part in text.split(",") if part.strip()]


def import_method(method: str, rcaeval_root: Path) -> Callable[..., dict[str, Any]]:
    sys.path.insert(0, str(rcaeval_root))
    sys.path.insert(0, str(rcaeval_root / "lib"))
    module_name = {
        "tracerca": "RCAEval.e2e.tracerca",
        "microrank": "RCAEval.e2e.microrank",
    }.get(method)
    if module_name is None:
        raise ValueError(f"Unsupported method: {method}")
    module = importlib.import_module(module_name)
    return getattr(module, method)


def load_trace_dataframe(case_dir: Path) -> pd.DataFrame:
    rows: list[dict[str, Any]] = []
    traces_dir = case_dir / "raw" / "traces"
    for path in sorted(traces_dir.glob("*_traces.jsonl")):
        with path.open("r", encoding="utf-8-sig") as fr:
            for line in fr:
                if not line.strip():
                    continue
                item = json.loads(line)
                service = canonical_service(str(item.get("service") or item.get("collector_query_service") or ""))
                operation = str(item.get("operation") or "unknown").strip() or "unknown"
                start_ts = parse_time_to_seconds(str(item.get("start_time") or item.get("timestamp")))
                duration_us = int(float(item.get("duration_ms") or 0.0) * 1000.0)
                rows.append(
                    {
                        "traceID": str(item.get("trace_id") or ""),
                        "spanID": str(item.get("span_id") or ""),
                        "parentSpanID": str(item.get("parent_span_id") or ""),
                        "serviceName": service,
                        "operationName": operation,
                        "methodName": operation,
                        "startTime": int(start_ts * 1_000_000),
                        "duration": duration_us,
                    }
                )
    return pd.DataFrame(rows)


def trace_ranks_to_services(ranks: list[Any]) -> list[str]:
    services: list[str] = []
    for rank in ranks:
        text = str(rank)
        service = text.split("_", 1)[0]
        services.append(canonical_service(service))
    return unique_ranked_services(services)


def main() -> None:
    parser = argparse.ArgumentParser(description="Run RCAEval trace-based baselines on MRCBench cases.")
    parser.add_argument("--mrcbench-root", default="MRCBench/Recshop")
    parser.add_argument("--rcaeval-root", default="MRCBench/baselines_src/RCAEval")
    parser.add_argument("--output-root", default="MRCBench/results")
    parser.add_argument("--methods", default="tracerca,microrank")
    parser.add_argument("--min-roots", type=int, default=1)
    parser.add_argument("--max-cases", type=int, default=None)
    parser.add_argument("--include-sample-ids", default=None)
    parser.add_argument("--k", default="1,3,5")
    args = parser.parse_args()

    root = Path(args.mrcbench_root)
    rcaeval_root = Path(args.rcaeval_root).resolve()
    output_root = Path(args.output_root)
    k_values = parse_k_values(args.k)
    methods = [part.strip() for part in args.methods.split(",") if part.strip()]
    cases = discover_cases(root, min_roots=args.min_roots, max_cases=args.max_cases)
    cases = filter_cases_by_sample_ids(cases, load_sample_ids(Path(args.include_sample_ids)) if args.include_sample_ids else None)

    for method in methods:
        func = import_method(method, rcaeval_root)
        out_dir = output_root / method
        rows: list[dict[str, Any]] = []
        predictions: list[dict[str, Any]] = []

        for idx, case in enumerate(cases, start=1):
            start = time.time()
            try:
                df = load_trace_dataframe(case.case_dir)
                inject_time = case_inject_time(case) * 1_000_000
                result = func(df, inject_time=inject_time, dataset="mrcbench")
                raw_ranks = list(result.get("ranks") or [])
                unscored_operations = list(result.get("unscored_operations") or [])
                unscored_span_count = int(result.get("unscored_span_count") or 0)
                ranked_services = trace_ranks_to_services(raw_ranks)
                error = ""
            except Exception as exc:
                raw_ranks = []
                unscored_operations = []
                unscored_span_count = 0
                ranked_services = []
                error = f"{type(exc).__name__}: {exc}"

            elapsed = time.time() - start
            metric_row = score_ranking(ranked_services, case.root_services, k_values)
            row = {
                "method": method,
                "sample_id": case.sample_id,
                "case_dir": str(case.case_dir),
                "root_count": case.root_count,
                "truth_services": "|".join(case.root_services),
                "pred_services": "|".join(ranked_services[: max(k_values)]),
                "answer_type": case.answer_type,
                "fault_category": case.category,
                "composition_type": case.composition,
                "interaction_pattern": case.interaction,
                "path_relation": case.path_relation,
                "elapsed_sec": round(elapsed, 6),
                "error": error,
                "unscored_operations": "|".join(unscored_operations),
                "unscored_span_count": unscored_span_count,
                **metric_row,
            }
            rows.append(row)
            predictions.append(
                {
                    "sample_id": case.sample_id,
                    "truth_services": list(case.root_services),
                    "raw_ranks": raw_ranks[:50],
                    "ranked_services": ranked_services,
                    "elapsed_sec": elapsed,
                    "error": error,
                    "unscored_operations": unscored_operations,
                    "unscored_span_count": unscored_span_count,
                }
            )
            print(f"[{method} {idx}/{len(cases)}] {case.sample_id} top={row['pred_services']} error={error}")

        summary = summarize(rows, k_values)
        summary_by_root_count = summarize_by_group(rows, "root_count", k_values)
        write_csv(out_dir / "per_case.csv", rows)
        write_json(out_dir / "predictions.json", predictions)
        write_json(
            out_dir / "summary.json",
            {
                "method": method,
                "source": "RCAEval",
                "k_values": k_values,
                "r_definition": "R = number of ground-truth root causes for each case",
                "summary": summary,
                "summary_by_root_count": summary_by_root_count,
            },
        )
        print(f"{method} summary:")
        print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
