from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

from mrcbench_common import (
    case_inject_time,
    discover_cases,
    load_service_metric_series,
    filter_cases_by_sample_ids,
    load_sample_ids,
    rank_metrics_to_services,
    score_ranking,
    summarize,
    summarize_by_group,
    unique_ranked_services,
    write_csv,
    write_json,
)


def parse_k_values(text: str) -> list[int]:
    return [int(part.strip()) for part in text.split(",") if part.strip()]


def main() -> None:
    parser = argparse.ArgumentParser(description="Run original BARO on MRCBench cases.")
    parser.add_argument("--mrcbench-root", default="MRCBench/Recshop")
    parser.add_argument("--baro-root", default="baro-main")
    parser.add_argument("--output-dir", default="MRCBench/results/baro")
    parser.add_argument("--min-roots", type=int, default=1)
    parser.add_argument("--max-cases", type=int, default=None)
    parser.add_argument("--include-sample-ids", default=None)
    parser.add_argument("--k", default="1,3,5")
    args = parser.parse_args()

    root = Path(args.mrcbench_root)
    baro_root = Path(args.baro_root).resolve()
    sys.path.insert(0, str(baro_root))

    from baro.root_cause_analysis import robust_scorer  # pyright: ignore[reportMissingImports]

    k_values = parse_k_values(args.k)
    cases = discover_cases(root, min_roots=args.min_roots, max_cases=args.max_cases)
    cases = filter_cases_by_sample_ids(cases, load_sample_ids(Path(args.include_sample_ids)) if args.include_sample_ids else None)
    out_dir = Path(args.output_dir)

    rows = []
    predictions = []
    for idx, case in enumerate(cases, start=1):
        start = time.time()
        metrics = load_service_metric_series(case)
        inject_time = case_inject_time(case)
        try:
            result = robust_scorer(metrics, inject_time=inject_time)
            metric_scores = result.get("scores", [])
            service_scores = rank_metrics_to_services(metric_scores)
            ranked_services = [item["candidate"] for item in service_scores]
            error = ""
        except Exception as exc:
            service_scores = []
            ranked_services = []
            error = f"{type(exc).__name__}: {exc}"

        elapsed = time.time() - start
        metric_row = score_ranking(ranked_services, case.root_services, k_values)
        row = {
            "method": "baro",
            "sample_id": case.sample_id,
            "case_dir": str(case.case_dir),
            "root_count": case.root_count,
            "truth_services": "|".join(case.root_services),
            "pred_services": "|".join(unique_ranked_services(ranked_services)[: max(k_values)]),
            "answer_type": case.answer_type,
            "fault_category": case.category,
            "composition_type": case.composition,
            "interaction_pattern": case.interaction,
            "path_relation": case.path_relation,
            "elapsed_sec": round(elapsed, 6),
            "error": error,
            **metric_row,
        }
        rows.append(row)
        predictions.append(
            {
                "sample_id": case.sample_id,
                "truth_services": list(case.root_services),
                "ranking": service_scores,
                "elapsed_sec": elapsed,
                "error": error,
            }
        )
        print(f"[{idx}/{len(cases)}] {case.sample_id} top={row['pred_services']} error={error}")

    summary = summarize(rows, k_values)
    summary_by_root_count = summarize_by_group(rows, "root_count", k_values)
    write_csv(out_dir / "per_case.csv", rows)
    write_json(out_dir / "predictions.json", predictions)
    write_json(
        out_dir / "summary.json",
        {
            "method": "baro",
            "k_values": k_values,
            "r_definition": "R = number of ground-truth root causes for each case",
            "summary": summary,
            "summary_by_root_count": summary_by_root_count,
        },
    )

    print("summary:")
    for key, value in summary.items():
        print(f"  {key}: {value:.6f}" if isinstance(value, float) else f"  {key}: {value}")


if __name__ == "__main__":
    main()
