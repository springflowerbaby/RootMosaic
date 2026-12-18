from __future__ import annotations

import argparse
import csv
import json
from collections import Counter
from datetime import datetime
from pathlib import Path
from typing import Any

from mrcbench_common import (
    score_ranking,
    summarize,
    summarize_by_group,
    unique_ranked_services,
    write_csv,
    write_json,
)


def parse_k_values(text: str) -> list[int]:
    return [int(part.strip()) for part in text.split(",") if part.strip()]


def read_jsonl(path: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8-sig") as handle:
        for line in handle:
            raw = line.strip()
            if raw:
                rows.append(json.loads(raw))
    return rows


def read_index(dataset_root: Path) -> dict[str, dict[str, Any]]:
    index_path = dataset_root / "index.jsonl"
    rows = read_jsonl(index_path)
    return {
        str(row.get("sample_id")): row
        for row in rows
        if row.get("system") == "trainticket" and row.get("sample_id")
    }


def metric_columns(k_values: list[int]) -> list[str]:
    columns: list[str] = []
    for k in k_values:
        columns.extend([f"Hit@{k}", f"Recall@{k}", f"FullHit@{k}", f"NDCG@{k}"])
    columns.extend(["Precision@R", "Recall@R", "F1@R", "FullHit@R", "NDCG@R"])
    return columns


def normalize_method(method: str) -> str:
    if method == "eadro_adapter":
        return "multimodal_rf"
    return method


def prediction_services(row: dict[str, Any]) -> list[str]:
    ranked = row.get("ranked_roots") or []
    candidates: list[str] = []
    for item in ranked:
        if isinstance(item, dict):
            value = item.get("entity") or item.get("candidate") or item.get("service") or item.get("name")
        else:
            value = item
        if value:
            candidates.append(str(value))
    return unique_ranked_services(candidates)


def truth_services(row: dict[str, Any], index_row: dict[str, Any] | None) -> list[str]:
    values = row.get("ground_truth")
    if not values and index_row:
        values = index_row.get("unique_root_causes") or index_row.get("root_causes")
    return unique_ranked_services(str(item) for item in (values or []) if str(item).strip())


def path_relation_for(index_row: dict[str, Any] | None, root_count: int) -> str:
    value = index_row.get("path_relation") if index_row else None
    if value:
        return str(value)
    if root_count <= 1:
        return "single_root"
    return "unknown"


def per_case_row(
    pred: dict[str, Any],
    index_by_sample: dict[str, dict[str, Any]],
    k_values: list[int],
    dataset_root: Path,
) -> dict[str, Any]:
    sample_id = str(pred.get("sample_id") or "")
    index_row = index_by_sample.get(sample_id)
    source_method = str(pred.get("method") or "")
    method = normalize_method(source_method)
    truths = truth_services(pred, index_row)
    preds = prediction_services(pred)
    root_count = int(index_row.get("root_count") if index_row else (pred.get("root_count") or len(truths)))
    relative_path = str((index_row or pred).get("relative_path") or "")
    scores = score_ranking(preds, truths, k_values)

    out: dict[str, Any] = {
        "method": method,
        "source_method": source_method,
        "sample_id": sample_id,
        "case_dir": str(dataset_root / relative_path) if relative_path else "",
        "relative_path": relative_path,
        "slot_id": str((index_row or pred).get("slot_id") or ""),
        "replicate_id": str((index_row or pred).get("replicate_id") or ""),
        "fold": int(pred.get("fold", -1)),
        "root_count": root_count,
        "truth_services": "|".join(truths),
        "pred_services": "|".join(preds),
        "answer_type": "single_root" if root_count == 1 else "multi_root",
        "fault_category": str((index_row or {}).get("category") or ""),
        "composition_type": str((index_row or {}).get("composition_type") or ""),
        "interaction_pattern": str((index_row or {}).get("interaction_pattern") or ""),
        "path_relation": path_relation_for(index_row, root_count),
        "elapsed_sec": "",
        "error": "" if pred.get("status") == "ok" else str(pred.get("status") or ""),
    }
    for column in metric_columns(k_values):
        out[column] = scores.get(column, 0.0)
    return out


def write_fold_outputs(
    rows: list[dict[str, Any]],
    output_root: Path,
    k_values: list[int],
) -> None:
    by_fold_method: dict[tuple[int, str], list[dict[str, Any]]] = {}
    for row in rows:
        key = (int(row["fold"]), str(row["method"]))
        by_fold_method.setdefault(key, []).append(row)

    for (fold, method), group in sorted(by_fold_method.items(), key=lambda item: item[0]):
        method_dir = output_root / "fold_runs" / f"F{fold}" / method
        ordered = sorted(group, key=lambda row: (str(row.get("sample_id")), str(row.get("relative_path"))))
        write_csv(method_dir / "per_case.csv", ordered)
        write_json(
            method_dir / "summary.json",
            {
                "method": method,
                "fold": fold,
                "k_values": k_values,
                "r_definition": "R = number of ground-truth root causes for each case",
                "summary": summarize(ordered, k_values),
                "summary_by_root_count": summarize_by_group(ordered, "root_count", k_values),
                "summary_by_interaction_pattern": summarize_by_group(
                    [row for row in ordered if int(row.get("root_count", 0)) >= 2],
                    "interaction_pattern",
                    k_values,
                ),
            },
        )


def write_manifest(
    rows: list[dict[str, Any]],
    input_files: list[Path],
    dataset_root: Path,
    output_root: Path,
    k_values: list[int],
) -> None:
    by_method = Counter(str(row["method"]) for row in rows)
    by_fold = Counter(str(row["fold"]) for row in rows)
    by_root_count = Counter(str(row["root_count"]) for row in rows)
    write_json(
        output_root / "manifest.json",
        {
            "created_at": datetime.now().isoformat(timespec="seconds"),
            "dataset_root": str(dataset_root),
            "source_prediction_files": [str(path) for path in input_files],
            "output_root": str(output_root),
            "schema_source": "recshop195_result_12methods / summarize_rerun_fold_results.py",
            "k_values": k_values,
            "metrics": [
                "n",
                "Hit@1",
                "Hit@3",
                "Recall@R",
                "F1@R",
                "FullHit@R",
                "FullHit@5",
                "NDCG@R",
                "NDCG@5",
            ],
            "method_note": {
                "multimodal_rf": "Legacy random-forest proxy; not an Eadro reproduction. Original source_method retained.",
            },
            "n_rows": len(rows),
            "methods": dict(sorted(by_method.items())),
            "folds": dict(sorted(by_fold.items())),
            "root_counts": dict(sorted(by_root_count.items())),
        },
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Convert TrainTicket MR1 prediction JSONL into MR2 fold-run schema.")
    parser.add_argument("--dataset-root", default=r"workspace/trainticket/datasets/k8s-v3.1-main")
    parser.add_argument(
        "--input-dir",
        default=r"workspace/trainticket/datasets/k8s-v3.1-main\_manifests\baseline_validation\fold4_baro_eadro_trainticket",
    )
    parser.add_argument(
        "--output-root",
        default=r"workspace/trainticket/datasets/k8s-v3.1-main\results\trainticket_mr1_result",
    )
    parser.add_argument("--k", default="1,3,5")
    args = parser.parse_args()

    dataset_root = Path(args.dataset_root)
    input_dir = Path(args.input_dir)
    output_root = Path(args.output_root)
    k_values = parse_k_values(args.k)
    input_files = [
        input_dir / "baro_predictions.jsonl",
        input_dir / "eadro_adapter_predictions.jsonl",
    ]
    missing = [path for path in input_files if not path.exists()]
    if missing:
        raise FileNotFoundError("Missing prediction files: " + ", ".join(str(path) for path in missing))

    index_by_sample = read_index(dataset_root)
    rows: list[dict[str, Any]] = []
    for path in input_files:
        for pred in read_jsonl(path):
            rows.append(per_case_row(pred, index_by_sample, k_values, dataset_root))

    write_fold_outputs(rows, output_root, k_values)
    write_manifest(rows, input_files, dataset_root, output_root, k_values)
    print(f"rows={len(rows)}")
    print(f"saved={output_root}")


if __name__ == "__main__":
    main()
