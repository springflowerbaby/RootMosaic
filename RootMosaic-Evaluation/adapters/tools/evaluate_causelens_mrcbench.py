from __future__ import annotations

import argparse
import json
from pathlib import Path

from mrcbench_common import (
    discover_cases,
    filter_cases_by_sample_ids,
    load_sample_ids,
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
    parser = argparse.ArgumentParser(description="Evaluate original CauseLens RCA output on MRCBench multi-root labels.")
    parser.add_argument("--rca-json", required=True)
    parser.add_argument("--truth-json", default="MRCBench/causelens_graph_v3/mrcbench_truth.json")
    parser.add_argument("--mrcbench-root", default="MRCBench/Recshop")
    parser.add_argument("--output-dir", default="MRCBench/results/causelens")
    parser.add_argument("--include-sample-ids", default=None)
    parser.add_argument("--k", default="1,3,5")
    args = parser.parse_args()

    k_values = parse_k_values(args.k)
    rca = json.loads(Path(args.rca_json).read_text(encoding="utf-8"))
    truth = json.loads(Path(args.truth_json).read_text(encoding="utf-8"))
    truth_by_ts = {int(item["timestamp"]): item for item in truth["test"]}
    include_ids = load_sample_ids(Path(args.include_sample_ids)) if args.include_sample_ids else None
    cases = filter_cases_by_sample_ids(discover_cases(Path(args.mrcbench_root), min_roots=1), include_ids)
    case_by_id = {case.sample_id: case for case in cases}

    rows = []
    predictions = []
    for item in rca.get("detail", []):
        ts = int(item.get("timestamp", -1))
        gt = truth_by_ts.get(ts)
        if not gt:
            continue
        if include_ids is not None and str(gt.get("sample_id", "")) not in include_ids:
            continue
        ranked = [str(cand.get("name") or "") for cand in item.get("cand", [])]
        metric_row = score_ranking(ranked, gt["truth_services"], k_values)
        case = case_by_id.get(str(gt.get("sample_id", "")))
        row = {
            "method": "causelens",
            "sample_id": gt.get("sample_id", ""),
            "timestamp": ts,
            "root_count": int(gt.get("root_count") or len(gt.get("truth_services", []))),
            "truth_services": "|".join(gt.get("truth_services", [])),
            "pred_services": "|".join(unique_ranked_services(ranked)[: max(k_values)]),
            "answer_type": gt.get("answer_type") or (case.answer_type if case else ""),
            "fault_category": gt.get("fault_category") or (case.category if case else ""),
            "composition_type": gt.get("composition_type") or (case.composition if case else ""),
            "interaction_pattern": gt.get("interaction_pattern") or (case.interaction if case else ""),
            "path_relation": gt.get("path_relation") or (case.path_relation if case else ""),
            **metric_row,
        }
        rows.append(row)
        predictions.append(
            {
                "sample_id": gt.get("sample_id", ""),
                "timestamp": ts,
                "truth_services": gt.get("truth_services", []),
                "ranking": item.get("cand", []),
            }
        )

    summary = summarize(rows, k_values)
    summary_by_root_count = summarize_by_group(rows, "root_count", k_values)
    out_dir = Path(args.output_dir)
    write_csv(out_dir / "per_case.csv", rows)
    write_json(out_dir / "predictions.json", predictions)
    write_json(
        out_dir / "summary.json",
        {
            "method": "causelens",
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
