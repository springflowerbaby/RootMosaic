from __future__ import annotations

import csv
import json
import math
import re
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable


@dataclass(frozen=True)
class MRCBenchCase:
    case_dir: Path
    sample_id: str
    root_count: int
    root_services: tuple[str, ...]
    fault_types: tuple[str, ...]
    category: str
    composition: str
    interaction: str
    answer_type: str
    path_relation: str
    groundtruth: dict[str, Any]


def parse_time_to_seconds(value: str) -> int:
    if not value:
        raise ValueError("empty timestamp")
    text = value.replace("Z", "+00:00")
    text = re.sub(r"(\.\d{6})\d+", r"\1", text)
    return int(datetime.fromisoformat(text).astimezone(timezone.utc).timestamp())


def canonical_service(name: str) -> str:
    text = str(name or "").strip().lower()
    text = text.replace("_service", "").replace("_api", "")
    text = text.replace("_", "-")
    text = re.sub(r"[^a-z0-9:.-]+", "-", text)
    text = re.sub(r"-+", "-", text).strip("-")
    text = re.sub(r"-(direct|probe|api|pod)$", "", text)

    aliases = {
        "node": "host",
        "node-vm": "host",
        "node.vm": "host",
        "mysql-items": "mysql",
        "mysql-items-lock": "mysql",
        "mysql-items-lock-injected": "mysql",
        "mysql:items": "mysql",
    }
    return aliases.get(text, text)


def candidate_to_service(candidate: str) -> str:
    text = str(candidate or "")
    if "__" in text:
        return canonical_service(text.split("__", 1)[0])
    if "::" in text:
        return canonical_service(text.split("::", 1)[0])
    return canonical_service(text)


def is_service_match(candidate: str, truth: str) -> bool:
    cand = canonical_service(candidate)
    gt = canonical_service(truth)
    if cand == gt:
        return True
    if gt == "mysql" and cand in {"mysql", "mysql-items-lock"}:
        return True
    if gt == "host" and cand in {"node", "node-vm"}:
        return True
    return False


def unique_ranked_services(candidates: Iterable[str]) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for item in candidates:
        service = candidate_to_service(item)
        if not service or service in seen:
            continue
        seen.add(service)
        out.append(service)
    return out


REC_SHOP_EDGES = {
    ("traffic", "catalog-gw"),
    ("catalog-gw", "catalog"),
    ("catalog-gw", "pricing-gw"),
    ("pricing-gw", "pricing"),
    ("catalog", "inventory"),
    ("catalog", "search"),
    ("catalog", "recommend"),
    ("recommend", "sasrec"),
    ("checkout", "inventory"),
    ("checkout", "pricing"),
    ("checkout", "user"),
    ("catalog", "mysql-items-lock"),
    ("inventory", "mysql-items-lock"),
}


def _reachable(src: str, dst: str, edges: set[tuple[str, str]]) -> bool:
    frontier = [src]
    seen = {src}
    while frontier:
        cur = frontier.pop()
        for left, right in edges:
            if left != cur or right in seen:
                continue
            if right == dst:
                return True
            seen.add(right)
            frontier.append(right)
    return False


def infer_path_relation(root_services: Iterable[str]) -> str:
    raw_roots = [canonical_service(service) for service in root_services if canonical_service(service)]
    if len(raw_roots) <= 1:
        return "single_root"
    roots = unique_ranked_services(raw_roots)
    if len(set(roots)) == 1:
        return "same_component"

    for idx, left in enumerate(roots):
        for right in roots[idx + 1 :]:
            if _reachable(left, right, REC_SHOP_EDGES) or _reachable(right, left, REC_SHOP_EDGES):
                return "ancestor_descendant"

    undirected_edges = REC_SHOP_EDGES | {(right, left) for left, right in REC_SHOP_EDGES}
    neighborhoods: list[set[str]] = []
    for root in roots:
        related = {root}
        for left, right in undirected_edges:
            if left == root:
                related.add(right)
        neighborhoods.append(related)
    shared = set.intersection(*neighborhoods) if neighborhoods else set()
    if shared:
        return "shared_neighbor"
    return "disjoint_paths"


def discover_cases(
    root: Path,
    min_roots: int = 2,
    max_cases: int | None = None,
) -> list[MRCBenchCase]:
    cases: list[MRCBenchCase] = []
    for gt_path in sorted(root.rglob("groundtruth.json")):
        gt = json.loads(gt_path.read_text(encoding="utf-8-sig"))
        root_count = int(gt.get("root_count") or len(gt.get("component_ground_truth", [])) or 0)
        if root_count < min_roots:
            continue
        metrics_path = gt_path.parent / "raw" / "metrics" / "metrics_v2.jsonl"
        eval_path = gt_path.parent / "eval" / "data.csv"
        if not metrics_path.exists() and not eval_path.exists():
            continue
        services = gt.get("root_cause_services") or [
            item.get("target_component", "")
            for item in gt.get("component_ground_truth", [])
        ]
        fault_types = gt.get("fault_types") or [
            item.get("fault_type", "")
            for item in gt.get("component_ground_truth", [])
        ]
        cases.append(
            MRCBenchCase(
                case_dir=gt_path.parent,
                sample_id=str(gt.get("sample_id") or gt_path.parent.name),
                root_count=root_count,
                root_services=tuple(unique_ranked_services(str(s) for s in services if str(s).strip())),
                fault_types=tuple(str(s) for s in fault_types if str(s).strip()),
                category=str(gt.get("fault_category", "")),
                composition=str(gt.get("composition_type", "")),
                interaction=str(gt.get("interaction_pattern", "")),
                answer_type=str(gt.get("answer_type", "")),
                path_relation=infer_path_relation(services),
                groundtruth=gt,
            )
        )
        if max_cases is not None and len(cases) >= max_cases:
            break
    return cases


def load_sample_ids(path: Path | None) -> set[str] | None:
    if path is None:
        return None
    data = json.loads(path.read_text(encoding="utf-8"))
    if isinstance(data, list):
        return {str(item) for item in data}
    if isinstance(data, dict):
        for key in ("test_sample_ids", "sample_ids", "samples"):
            values = data.get(key)
            if isinstance(values, list):
                return {str(item) for item in values}
    raise ValueError(f"Cannot load sample ids from {path}")


def filter_cases_by_sample_ids(
    cases: list[MRCBenchCase],
    sample_ids: set[str] | None,
) -> list[MRCBenchCase]:
    if sample_ids is None:
        return cases
    return [case for case in cases if case.sample_id in sample_ids]


def case_inject_time(case: MRCBenchCase) -> int:
    eval_inject = case.case_dir / "eval" / "inject_time.txt"
    if eval_inject.exists():
        return int(float(eval_inject.read_text(encoding="utf-8").strip()))

    starts: list[int] = []
    for item in case.groundtruth.get("component_ground_truth", []):
        ts = item.get("injected_at")
        if ts:
            starts.append(parse_time_to_seconds(ts))
    if starts:
        return min(starts)
    manifest = case.case_dir / "raw" / "metrics" / "manifest.json"
    if manifest.exists():
        data = json.loads(manifest.read_text(encoding="utf-8"))
        start = data.get("stage_windows", {}).get("during_fault", {}).get("window_start_at")
        if start:
            return parse_time_to_seconds(start)
    raise ValueError(f"Cannot infer injection time for {case.case_dir}")


def observed_service(record: dict[str, Any]) -> str:
    service = str(record.get("service") or "").strip()
    labels = record.get("labels") if isinstance(record.get("labels"), dict) else {}
    carrier = str(labels.get("carrier_name") or "").strip()
    if service == "traffic-probe" and carrier:
        return carrier
    return service


def load_service_metric_series(case: MRCBenchCase) -> dict[str, list[list[float]]]:
    eval_path = case.case_dir / "eval" / "data.csv"
    if eval_path.exists():
        return load_eval_metric_series(eval_path)

    path = case.case_dir / "raw" / "metrics" / "metrics_v2.jsonl"
    buckets: dict[tuple[str, str, int], list[float]] = defaultdict(list)

    with path.open("r", encoding="utf-8-sig") as fr:
        for line in fr:
            if not line.strip():
                continue
            row = json.loads(line)
            service = canonical_service(observed_service(row))
            metric = str(row.get("metric") or "value").strip()
            value = row.get("value")
            if not service or value is None:
                continue
            try:
                num = float(value)
                if math.isnan(num) or math.isinf(num):
                    continue
                ts = parse_time_to_seconds(str(row["timestamp"]))
            except Exception:
                continue
            metric_name = re.sub(r"[^a-zA-Z0-9_.:-]+", "_", metric).strip("_") or "value"
            buckets[(service, metric_name, ts)].append(num)

    series: dict[str, list[list[float]]] = defaultdict(list)
    for (service, metric, ts), values in sorted(buckets.items(), key=lambda x: (x[0][0], x[0][1], x[0][2])):
        if not values:
            continue
        key = f"{service}__{metric}"
        series[key].append([int(ts), float(sum(values) / len(values))])
    return dict(series)


def load_eval_metric_series(path: Path) -> dict[str, list[list[float]]]:
    series: dict[str, list[list[float]]] = defaultdict(list)
    leakage_columns = {
        "stage",
        "fault_window_membership",
        "carrier_role",
        "labels.carrier_role",
    }

    with path.open("r", encoding="utf-8-sig", newline="") as fr:
        reader = csv.DictReader(fr)
        for row in reader:
            try:
                ts = int(float(row.get("time", "")))
            except Exception:
                continue

            for column, raw_value in row.items():
                if not column or column == "time" or column in leakage_columns:
                    continue
                if raw_value is None or raw_value == "":
                    continue
                try:
                    value = float(raw_value)
                    if math.isnan(value) or math.isinf(value):
                        continue
                except Exception:
                    continue
                metric_name = str(column).strip()
                if not metric_name or metric_name.startswith("labels."):
                    continue
                if metric_name.endswith("_bytes"):
                    value = value / 1_000_000.0
                series[metric_name].append([ts, value])
    return dict(series)


def rank_metrics_to_services(metric_scores: Iterable[Any]) -> list[dict[str, Any]]:
    service_scores: dict[str, float] = {}
    service_best_metric: dict[str, str] = {}
    for item in metric_scores:
        if isinstance(item, dict):
            candidate = str(item.get("candidate") or item.get("name") or item.get("metric") or "")
            score = float(item.get("score") or 0.0)
        else:
            candidate = str(item[0])
            score = float(item[1])
        service = candidate_to_service(candidate)
        if not service:
            continue
        if service not in service_scores or score > service_scores[service]:
            service_scores[service] = score
            service_best_metric[service] = candidate
    return [
        {"candidate": service, "score": score, "source_metric": service_best_metric.get(service, "")}
        for service, score in sorted(service_scores.items(), key=lambda kv: kv[1], reverse=True)
    ]


def _score_at_k(ranked: list[str], truths: list[str], k: int) -> dict[str, float]:
    truth_set = set(truths)
    topk = ranked[:k]
    matched: set[str] = set()
    dcg = 0.0

    for idx, cand in enumerate(topk, start=1):
        for gt in truth_set:
            if gt not in matched and is_service_match(cand, gt):
                matched.add(gt)
                dcg += 1.0 / math.log2(idx + 1)
                break

    hits = len(matched)
    precision = hits / float(k) if k else 0.0
    recall = hits / float(len(truth_set)) if truth_set else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    ideal_hits = min(len(truth_set), k)
    idcg = sum(1.0 / math.log2(idx + 1) for idx in range(1, ideal_hits + 1))

    return {
        "Hit": 1.0 if hits > 0 else 0.0,
        "Precision": precision,
        "Recall": recall,
        "F1": f1,
        "FullHit": 1.0 if hits >= len(truth_set) and truth_set else 0.0,
        "NDCG": dcg / idcg if idcg else 0.0,
    }


def score_ranking(ranked_services: list[str], truth_services: Iterable[str], k_values: Iterable[int]) -> dict[str, float]:
    truths = []
    seen_truths = set()
    for service in truth_services:
        canon = canonical_service(service)
        if canon and canon not in seen_truths:
            seen_truths.add(canon)
            truths.append(canon)

    result: dict[str, float] = {}
    if not truths:
        for k in k_values:
            result[f"Hit@{k}"] = 0.0
            result[f"Recall@{k}"] = 0.0
            result[f"FullHit@{k}"] = 0.0
            result[f"NDCG@{k}"] = 0.0
        for metric in ("Precision", "Recall", "F1", "FullHit", "NDCG"):
            result[f"{metric}@R"] = 0.0
        return result

    ranked = unique_ranked_services(ranked_services)
    for k in k_values:
        scores = _score_at_k(ranked, truths, k)
        for metric in ("Hit", "Recall", "FullHit", "NDCG"):
            result[f"{metric}@{k}"] = scores[metric]

    r_scores = _score_at_k(ranked, truths, len(truths))
    for metric in ("Precision", "Recall", "F1", "FullHit", "NDCG"):
        result[f"{metric}@R"] = r_scores[metric]
    return result


def summarize(rows: list[dict[str, Any]], k_values: Iterable[int]) -> dict[str, Any]:
    metric_names = [
        f"{metric}@{k}"
        for k in k_values
        for metric in ("Hit", "Recall", "FullHit", "NDCG")
    ]
    metric_names.extend(["Precision@R", "Recall@R", "F1@R", "FullHit@R", "NDCG@R"])
    out: dict[str, Any] = {"n": len(rows)}
    for name in metric_names:
        vals = [float(row.get(name, 0.0)) for row in rows]
        out[name] = sum(vals) / len(vals) if vals else 0.0
    return out


def summarize_by_group(rows: list[dict[str, Any]], group_key: str, k_values: Iterable[int]) -> dict[str, Any]:
    groups: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        groups[str(row.get(group_key, ""))].append(row)
    return {
        key: summarize(group_rows, k_values)
        for key, group_rows in sorted(groups.items(), key=lambda item: item[0])
    }


def write_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")


def write_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        path.write_text("", encoding="utf-8")
        return
    fieldnames: list[str] = []
    for row in rows:
        for key in row:
            if key not in fieldnames:
                fieldnames.append(key)
    with path.open("w", encoding="utf-8-sig", newline="") as fw:
        writer = csv.DictWriter(fw, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
