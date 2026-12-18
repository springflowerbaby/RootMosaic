from __future__ import annotations

import argparse
import json
import math
import statistics
import time
import warnings
from collections import defaultdict
from pathlib import Path
from typing import Any, Dict, Iterable, List, Tuple

warnings.filterwarnings("ignore")




K_FIXED = (1, 3, 5)


def read_json(path: Path) -> Dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8-sig"))


def iter_jsonl(path: Path) -> Iterable[Dict[str, Any]]:
    with path.open("r", encoding="utf-8-sig") as handle:
        for line in handle:
            raw = line.strip()
            if raw:
                yield json.loads(raw)


def median_iqr(values: List[float]) -> Tuple[float, float]:
    import numpy as np
    if not values:
        return 0.0, 1.0
    arr = np.asarray(values, dtype=float)
    med = float(np.median(arr))
    q75, q25 = np.percentile(arr, [75, 25])
    iqr = float(q75 - q25)
    if not math.isfinite(iqr) or iqr <= 1e-12:
        iqr = 1.0
    return med, iqr


def safe_mean(values: List[float]) -> float:
    return float(sum(values) / len(values)) if values else 0.0


def robust_stage_score(pre_values: List[float], during_values: List[float]) -> float:
    import numpy as np
    if len(pre_values) < 4 or not during_values:
        return 0.0
    med, iqr = median_iqr(pre_values)
    arr = np.asarray(during_values, dtype=float)
    score = float(np.max(np.abs(arr - med) / iqr))
    if not math.isfinite(score):
        return 0.0
    return score


def metric_service_features(metrics_path: Path, candidate_services: List[str]) -> Dict[str, Dict[str, float]]:
    values: Dict[Tuple[str, str], Dict[str, List[float]]] = defaultdict(lambda: {"pre_fault": [], "during_fault": []})
    candidates = set(candidate_services)
    for rec in iter_jsonl(metrics_path):
        stage = rec.get("stage")
        if stage not in ("pre_fault", "during_fault"):
            continue
        service = rec.get("service") or ""
        if service not in candidates:
            continue
        metric = rec.get("metric") or ""
        if not metric:
            continue
        value = rec.get("value")
        if isinstance(value, bool):
            value = 1.0 if value else 0.0
        try:
            value = float(value)
        except (TypeError, ValueError):
            continue
        if not math.isfinite(value):
            continue
        values[(service, metric)][stage].append(value)

    by_service: Dict[str, List[float]] = defaultdict(list)
    for (service, _metric), stage_values in values.items():
        by_service[service].append(
            robust_stage_score(stage_values["pre_fault"], stage_values["during_fault"])
        )

    out: Dict[str, Dict[str, float]] = {}
    for service in candidate_services:
        scores = sorted(by_service.get(service, []), reverse=True)
        out[service] = {
            "metric_score_max": float(scores[0]) if scores else 0.0,
            "metric_score_top3_mean": safe_mean(scores[:3]),
            "metric_score_top5_mean": safe_mean(scores[:5]),
            "metric_score_mean": safe_mean(scores),
            "metric_observed_count": float(len(scores)),
        }
    return out


def trace_stage_stats(path: Path, candidate_services: List[str]) -> Dict[str, Dict[str, float]]:
    import numpy as np
    candidates = set(candidate_services)
    stats: Dict[str, Dict[str, Any]] = defaultdict(lambda: {"count": 0, "durations": [], "errors": 0})
    if not path.exists():
        return {}
    for rec in iter_jsonl(path):
        service = rec.get("service") or ""
        if service not in candidates:
            continue
        stats[service]["count"] += 1
        try:
            duration = float(rec.get("duration_ms", 0.0))
        except (TypeError, ValueError):
            duration = 0.0
        if math.isfinite(duration):
            stats[service]["durations"].append(duration)
        for tag in rec.get("tags") or []:
            if tag.get("key") == "http.status_code":
                try:
                    if int(tag.get("value")) >= 500:
                        stats[service]["errors"] += 1
                except (TypeError, ValueError):
                    pass
    out: Dict[str, Dict[str, float]] = {}
    for service, item in stats.items():
        durations = item["durations"]
        out[service] = {
            "count": float(item["count"]),
            "latency_mean": safe_mean(durations),
            "latency_p95": float(np.percentile(durations, 95)) if durations else 0.0,
            "errors": float(item["errors"]),
        }
    return out


def trace_service_features(case_dir: Path, candidate_services: List[str]) -> Dict[str, Dict[str, float]]:
    pre = trace_stage_stats(case_dir / "raw" / "traces" / "pre_fault_traces.jsonl", candidate_services)
    during = trace_stage_stats(case_dir / "raw" / "traces" / "during_fault_traces.jsonl", candidate_services)
    out: Dict[str, Dict[str, float]] = {}
    for service in candidate_services:
        p = pre.get(service, {})
        d = during.get(service, {})
        pre_count = p.get("count", 0.0)
        during_count = d.get("count", 0.0)
        pre_lat = p.get("latency_mean", 0.0)
        during_lat = d.get("latency_mean", 0.0)
        out[service] = {
            "trace_count_delta_abs": abs(during_count - pre_count),
            "trace_count_ratio": (during_count + 1.0) / (pre_count + 1.0),
            "trace_latency_delta_abs": abs(during_lat - pre_lat),
            "trace_p95_delta_abs": abs(d.get("latency_p95", 0.0) - p.get("latency_p95", 0.0)),
            "trace_error_delta": max(0.0, d.get("errors", 0.0) - p.get("errors", 0.0)),
        }
    return out


def count_lines(path: Path) -> int:
    if not path.exists():
        return 0
    count = 0
    with path.open("rb") as handle:
        for _ in handle:
            count += 1
    return count


def log_service_features(case_dir: Path, candidate_services: List[str]) -> Dict[str, Dict[str, float]]:
    manifest_path = case_dir / "raw" / "logs" / "manifest.json"
    stage_stats: Dict[str, Dict[str, Dict[str, float]]] = defaultdict(lambda: defaultdict(lambda: {"bytes": 0.0, "lines": 0.0}))
    if manifest_path.exists():
        manifest = read_json(manifest_path)
        for item in manifest.get("files", []):
            stage = item.get("stage")
            service = item.get("service")
            if stage not in ("pre_fault", "during_fault") or service not in candidate_services:
                continue
            artifact = item.get("artifact")
            path = case_dir / artifact if artifact else None
            size = item.get("bytes")
            if size is None and path and path.exists():
                size = path.stat().st_size
            stage_stats[stage][service]["bytes"] += float(size or 0.0)
            if path:
                stage_stats[stage][service]["lines"] += float(count_lines(path))
    out: Dict[str, Dict[str, float]] = {}
    for service in candidate_services:
        p = stage_stats["pre_fault"][service]
        d = stage_stats["during_fault"][service]
        out[service] = {
            "log_bytes_delta_abs": abs(d["bytes"] - p["bytes"]),
            "log_bytes_ratio": (d["bytes"] + 1.0) / (p["bytes"] + 1.0),
            "log_lines_delta_abs": abs(d["lines"] - p["lines"]),
            "log_lines_ratio": (d["lines"] + 1.0) / (p["lines"] + 1.0),
        }
    return out


def load_index(dataset_root: Path) -> List[Dict[str, Any]]:
    rows = [json.loads(line) for line in (dataset_root / "index.jsonl").read_text(encoding="utf-8-sig").splitlines() if line.strip()]
    return [row for row in rows if row.get("system") == "trainticket"]


def candidate_services(rows: List[Dict[str, Any]], dataset_root: Path) -> List[str]:
    services = set()
    for row in rows:
        case_dir = dataset_root / row["relative_path"]
        metadata_path = case_dir / "metadata.json"
        if metadata_path.exists():
            metadata = read_json(metadata_path)
            services.update(metadata.get("active_components") or [])
        services.update(row.get("unique_root_causes") or [])
    return sorted(s for s in services if s)


def case_feature_record(row: Dict[str, Any], dataset_root: Path, services: List[str]) -> Dict[str, Any]:
    case_dir = dataset_root / row["relative_path"]
    started = time.time()
    metric_features = metric_service_features(case_dir / "raw" / "metrics" / "metrics_v2.jsonl", services)
    trace_features = trace_service_features(case_dir, services)
    log_features = log_service_features(case_dir, services)
    service_features = {}
    for service in services:
        merged = {}
        merged.update(metric_features.get(service, {}))
        merged.update(trace_features.get(service, {}))
        merged.update(log_features.get(service, {}))
        service_features[service] = merged
    return {
        "sample_id": row["sample_id"],
        "slot_id": row["slot_id"],
        "replicate_id": row["replicate_id"],
        "relative_path": row["relative_path"],
        "root_count": row.get("root_count", 0),
        "unique_root_causes": row.get("unique_root_causes") or [],
        "category": row.get("category"),
        "composition_type": row.get("composition_type"),
        "interaction_pattern": row.get("interaction_pattern"),
        "service_features": service_features,
        "extract_seconds": time.time() - started,
    }


def build_or_load_features(dataset_root: Path, output_dir: Path, force: bool = False) -> Tuple[List[Dict[str, Any]], List[str]]:
    feature_path = output_dir / "trainticket_service_features.jsonl"
    service_path = output_dir / "candidate_services.json"
    rows = load_index(dataset_root)
    services = candidate_services(rows, dataset_root)
    if feature_path.exists() and service_path.exists() and not force:
        cached_services = read_json(service_path)["services"]
        records = [json.loads(line) for line in feature_path.read_text(encoding="utf-8-sig").splitlines() if line.strip()]
        if len(records) == len(rows):
            return records, cached_services

    output_dir.mkdir(parents=True, exist_ok=True)
    service_path.write_text(json.dumps({"services": services}, ensure_ascii=False, indent=2), encoding="utf-8")

    records = []
    seen_sample_ids = set()
    if feature_path.exists() and not force:
        for line in feature_path.read_text(encoding="utf-8-sig").splitlines():
            if not line.strip():
                continue
            record = json.loads(line)
            records.append(record)
            seen_sample_ids.add(record["sample_id"])

    mode = "a" if records and not force else "w"
    if force:
        records = []
        seen_sample_ids = set()

    with feature_path.open(mode, encoding="utf-8") as handle:
        for index, row in enumerate(rows, start=1):
            if row["sample_id"] in seen_sample_ids:
                continue
            record = case_feature_record(row, dataset_root, services)
            records.append(record)
            handle.write(json.dumps(record, ensure_ascii=False) + "\n")
            handle.flush()
            print(
                f"feature {len(records)}/{len(rows)} source_index={index} {record['slot_id']}/{record['replicate_id']} "
                f"root={record['root_count']} seconds={record['extract_seconds']:.1f}",
                flush=True,
            )
    return records, services


def build_fold4(records: List[Dict[str, Any]]) -> Dict[str, Any]:
    fault_records = [r for r in records if int(r.get("root_count") or 0) > 0]
    slot_root: Dict[str, int] = {}
    for rec in fault_records:
        slot_root[rec["slot_id"]] = int(rec["root_count"])
    grouped: Dict[int, List[str]] = defaultdict(list)
    for slot, root_count in slot_root.items():
        grouped[root_count].append(slot)
    folds = [{"fold": i, "test_slots": []} for i in range(4)]
    for root_count in sorted(grouped):
        for offset, slot in enumerate(sorted(grouped[root_count])):
            folds[offset % 4]["test_slots"].append(slot)
    all_fault_slots = set(slot_root)
    for fold in folds:
        test_slots = set(fold["test_slots"])
        fold["test_slots"] = sorted(test_slots)
        fold["train_fault_slots"] = sorted(all_fault_slots - test_slots)
        fold["test_case_count"] = sum(1 for r in fault_records if r["slot_id"] in test_slots)
        fold["train_fault_case_count"] = sum(1 for r in fault_records if r["slot_id"] not in test_slots)
        fold["test_root_distribution"] = dict(
            sorted(
                {
                    str(rc): sum(1 for r in fault_records if r["slot_id"] in test_slots and int(r["root_count"]) == rc)
                    for rc in sorted(set(slot_root.values()))
                }.items()
            )
        )
    return {"folds": folds}


def ranked_from_scores(scores: Dict[str, float]) -> List[Dict[str, Any]]:
    return [
        {"rank": index + 1, "entity": service, "score": float(score)}
        for index, (service, score) in enumerate(sorted(scores.items(), key=lambda item: (-item[1], item[0])))
    ]


def baro_predict(record: Dict[str, Any], services: List[str]) -> List[Dict[str, Any]]:
    scores = {
        service: float(record["service_features"].get(service, {}).get("metric_score_max", 0.0))
        for service in services
    }
    return ranked_from_scores(scores)


def feature_names(records: List[Dict[str, Any]], services: List[str]) -> List[str]:
    names = set()
    for rec in records:
        for service in services:
            names.update(rec["service_features"].get(service, {}).keys())
    return sorted(names)


def multimodal_rf_train_predict(
    train_records: List[Dict[str, Any]],
    test_records: List[Dict[str, Any]],
    services: List[str],
    names: List[str],
    seed: int,
) -> Dict[str, List[Dict[str, Any]]]:
    import numpy as np
    from sklearn.ensemble import RandomForestClassifier
    x_train = []
    y_train = []
    for rec in train_records:
        roots = set(rec.get("unique_root_causes") or [])
        for service in services:
            feats = rec["service_features"].get(service, {})
            x_train.append([float(feats.get(name, 0.0)) for name in names])
            y_train.append(1 if service in roots else 0)
    clf = RandomForestClassifier(
        n_estimators=300,
        max_depth=8,
        min_samples_leaf=2,
        class_weight="balanced",
        random_state=seed,
        n_jobs=1,
    )
    clf.fit(np.asarray(x_train, dtype=float), np.asarray(y_train, dtype=int))

    predictions: Dict[str, List[Dict[str, Any]]] = {}
    for rec in test_records:
        x_test = []
        for service in services:
            feats = rec["service_features"].get(service, {})
            x_test.append([float(feats.get(name, 0.0)) for name in names])
        probs = clf.predict_proba(np.asarray(x_test, dtype=float))
        if isinstance(probs, list):
            positive = np.asarray([p[:, 1] if p.shape[1] > 1 else np.zeros(p.shape[0]) for p in probs]).mean(axis=0)
        elif probs.shape[1] > 1:
            positive = probs[:, 1]
        else:
            positive = np.zeros(len(services))
        predictions[rec["sample_id"]] = ranked_from_scores({s: float(positive[i]) for i, s in enumerate(services)})
    return predictions


def score_case(ranked: List[Dict[str, Any]], roots: List[str]) -> Dict[str, float]:
    gt = list(dict.fromkeys(roots))
    gt_set = set(gt)
    entities = [item["entity"] for item in ranked]
    out: Dict[str, float] = {}
    for k in K_FIXED:
        top = entities[:k]
        hits = len(gt_set.intersection(top))
        precision = hits / float(k)
        recall = hits / float(len(gt_set)) if gt_set else 0.0
        out[f"Precision@{k}"] = precision
        out[f"Recall@{k}"] = recall
        out[f"F1@{k}"] = 2 * precision * recall / (precision + recall) if precision + recall > 0 else 0.0
        out[f"nDCG@{k}"] = ndcg_at_k(entities, gt_set, k)
    natural_k = max(1, len(gt_set))
    top_natural = entities[:natural_k]
    hits_natural = len(gt_set.intersection(top_natural))
    out["Precision@GT"] = hits_natural / float(natural_k)
    out["Recall@GT"] = hits_natural / float(len(gt_set)) if gt_set else 0.0
    out["F1@GT"] = (
        2 * out["Precision@GT"] * out["Recall@GT"] / (out["Precision@GT"] + out["Recall@GT"])
        if out["Precision@GT"] + out["Recall@GT"] > 0
        else 0.0
    )
    out["nDCG@GT"] = ndcg_at_k(entities, gt_set, natural_k)
    out["ExactMatch@GT"] = 1.0 if set(top_natural) == gt_set else 0.0
    out["RootSetRecall@GT"] = out["Recall@GT"]
    out["MAP"] = average_precision(entities, gt_set)
    out["MRR"] = reciprocal_rank(entities, gt_set)
    return out


def ndcg_at_k(entities: List[str], gt_set: set, k: int) -> float:
    dcg = 0.0
    for idx, entity in enumerate(entities[:k], start=1):
        rel = 1.0 if entity in gt_set else 0.0
        dcg += rel / math.log2(idx + 1)
    ideal_hits = min(k, len(gt_set))
    idcg = sum(1.0 / math.log2(idx + 1) for idx in range(1, ideal_hits + 1))
    return dcg / idcg if idcg > 0 else 0.0


def average_precision(entities: List[str], gt_set: set) -> float:
    if not gt_set:
        return 0.0
    hits = 0
    total = 0.0
    for idx, entity in enumerate(entities, start=1):
        if entity in gt_set:
            hits += 1
            total += hits / float(idx)
    return total / float(len(gt_set))


def reciprocal_rank(entities: List[str], gt_set: set) -> float:
    for idx, entity in enumerate(entities, start=1):
        if entity in gt_set:
            return 1.0 / float(idx)
    return 0.0


def mean_metrics(case_scores: List[Dict[str, float]]) -> Dict[str, float]:
    if not case_scores:
        return {}
    keys = sorted(case_scores[0].keys())
    return {key: float(statistics.mean(score[key] for score in case_scores)) for key in keys}


def summarize_folds(fold_metrics: List[Dict[str, Any]]) -> Dict[str, Dict[str, float]]:
    keys = sorted(fold_metrics[0]["metrics"].keys())
    summary = {}
    for key in keys:
        vals = [fold["metrics"][key] for fold in fold_metrics]
        summary[key] = {
            "mean": float(statistics.mean(vals)),
            "std": float(statistics.stdev(vals)) if len(vals) > 1 else 0.0,
        }
    return summary


def evaluate_method(
    method: str,
    records: List[Dict[str, Any]],
    services: List[str],
    folds: Dict[str, Any],
    output_dir: Path,
) -> Dict[str, Any]:
    fault_records = [r for r in records if int(r.get("root_count") or 0) > 0]
    baseline_records = [r for r in records if int(r.get("root_count") or 0) == 0]
    names = feature_names(records, services)
    prediction_path = output_dir / f"{method}_predictions.jsonl"
    fold_results = []
    with prediction_path.open("w", encoding="utf-8") as pred_handle:
        for fold in folds["folds"]:
            test_slots = set(fold["test_slots"])
            test_records = [r for r in fault_records if r["slot_id"] in test_slots]
            train_records = [r for r in fault_records if r["slot_id"] not in test_slots] + baseline_records
            started = time.time()
            if method == "baro":
                predictions = {rec["sample_id"]: baro_predict(rec, services) for rec in test_records}
                train_case_count = 0
            elif method == "multimodal_rf":
                predictions = multimodal_rf_train_predict(train_records, test_records, services, names, seed=42 + int(fold["fold"]))
                train_case_count = len(train_records)
            else:
                raise ValueError(method)

            case_scores = []
            for rec in test_records:
                ranked = predictions[rec["sample_id"]]
                score = score_case(ranked, rec["unique_root_causes"])
                case_scores.append(score)
                pred_handle.write(
                    json.dumps(
                        {
                            "dataset_id": "k8s-v3.1-main",
                            "system": "trainticket",
                            "sample_id": rec["sample_id"],
                            "slot_id": rec["slot_id"],
                            "replicate_id": rec["replicate_id"],
                            "relative_path": rec["relative_path"],
                            "fold": fold["fold"],
                            "method": method,
                            "granularity": "service",
                            "ground_truth": rec["unique_root_causes"],
                            "ranked_roots": ranked,
                            "metrics": score,
                            "status": "ok",
                        },
                        ensure_ascii=False,
                    )
                    + "\n"
                )
            fold_results.append(
                {
                    "fold": fold["fold"],
                    "test_slots": fold["test_slots"],
                    "test_case_count": len(test_records),
                    "train_case_count": train_case_count,
                    "runtime_seconds": time.time() - started,
                    "metrics": mean_metrics(case_scores),
                }
            )
            print(
                f"{method} fold={fold['fold']} test_cases={len(test_records)} "
                f"R@1={fold_results[-1]['metrics'].get('Recall@1', 0):.4f} "
                f"R@GT={fold_results[-1]['metrics'].get('Recall@GT', 0):.4f}",
                flush=True,
            )
    return {
        "method": method,
        "fold_results": fold_results,
        "summary_mean_std": summarize_folds(fold_results),
        "prediction_file": str(prediction_path),
        "feature_names": names,
    }


def format_mean_std(value: Dict[str, float]) -> str:
    return f"{value['mean']:.4f} +/- {value['std']:.4f}"


def write_markdown(report: Dict[str, Any], output_dir: Path) -> None:
    lines = [
        "# TrainTicket Fold-4 BARO / Multimodal RF Validation",
        "",
        f"Generated: `{report['generated_at']}`",
        "",
        "## Scope",
        "",
        "- System: TrainTicket only",
        "- Test cases: fault cases only (`root_count > 0`), 250 runs from 50 slots",
        "- Baseline cases: 25 no-fault runs used as additional negative training cases for `multimodal_rf` only",
        "- Split: 4 folds, grouped by `slot_id` and stratified by `root_count`",
        "",
        "## Method Note",
        "",
        "- `baro`: BARO RobustScaler-style metric anomaly ranking, aggregated from metric-level scores to service-level scores.",
        "- `multimodal_rf`: supervised random-forest baseline using metrics/traces/logs statistics; not Eadro. Use the dedicated Eadro runner for the upstream network.",
        "",
        "## Fold Layout",
        "",
        "| fold | test slots | test cases | root distribution |",
        "|---:|---:|---:|---|",
    ]
    for fold in report["folds"]["folds"]:
        lines.append(
            f"| {fold['fold']} | {len(fold['test_slots'])} | {fold['test_case_count']} | {fold['test_root_distribution']} |"
        )
    lines.extend(["", "## Mean +/- Std Across Folds", ""])
    metrics = [
        "Recall@1",
        "Recall@3",
        "Recall@5",
        "Precision@1",
        "Precision@3",
        "Precision@5",
        "F1@1",
        "F1@3",
        "F1@5",
        "MAP",
        "MRR",
        "nDCG@1",
        "nDCG@3",
        "nDCG@5",
        "Recall@GT",
        "ExactMatch@GT",
        "RootSetRecall@GT",
    ]
    lines.append("| method | " + " | ".join(metrics) + " |")
    lines.append("|---|" + "|".join(["---:"] * len(metrics)) + "|")
    for result in report["results"]:
        row = [result["method"]]
        for metric in metrics:
            row.append(format_mean_std(result["summary_mean_std"][metric]))
        lines.append("| " + " | ".join(row) + " |")
    lines.extend(["", "## Output Files", ""])
    lines.append("- Machine-readable report: `report.json`")
    for result in report["results"]:
        lines.append(f"- Predictions for `{result['method']}`: `{Path(result['prediction_file']).name}`")
    (output_dir / "report.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--dataset-root",
        default=r"workspace/trainticket/datasets/k8s-v3.1-main",
    )
    parser.add_argument("--force-features", action="store_true")
    args = parser.parse_args()

    dataset_root = Path(args.dataset_root)
    output_dir = dataset_root / "_manifests" / "baseline_validation" / "fold4_baro_multimodal_rf_trainticket"
    output_dir.mkdir(parents=True, exist_ok=True)
    records, services = build_or_load_features(dataset_root, output_dir, force=args.force_features)
    folds = build_fold4(records)
    (output_dir / "folds.json").write_text(json.dumps(folds, ensure_ascii=False, indent=2), encoding="utf-8")

    results = [
        evaluate_method("baro", records, services, folds, output_dir),
        evaluate_method("multimodal_rf", records, services, folds, output_dir),
    ]
    report = {
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "dataset_root": str(dataset_root),
        "candidate_services": services,
        "folds": folds,
        "results": results,
        "notes": [
            "This script runs BARO and a random-forest baseline; it does not run Eadro.",
            "multimodal_rf is a supervised multimodal proxy for dataset validation, not a final paper-quality official Eadro reproduction.",
        ],
    }
    (output_dir / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    write_markdown(report, output_dir)
    print(f"WROTE {output_dir / 'report.md'}")


if __name__ == "__main__":
    main()
