from __future__ import annotations

import math
import statistics
from collections import defaultdict
from pathlib import Path
from typing import Any, Iterable

from .entities import EntityRegistry
from .io_utils import read_json, read_jsonl, write_csv, write_json, write_jsonl, sha256_file
from .metrics import CORE_METRICS, paired_detection_metrics, score_ranking
from .method_identity import validate_method_identity


def _mean(values: list[float]) -> float:
    return sum(values) / len(values) if values else math.nan


def _std(values: list[float]) -> float:
    return statistics.stdev(values) if len(values) > 1 else (0.0 if values else math.nan)


def _metric_summary(rows: list[dict[str, Any]], metric_names: list[str]) -> dict[str, Any]:
    result: dict[str, Any] = {"n": len(rows)}
    for metric in metric_names:
        result[metric] = _mean([float(row[metric]) for row in rows])
    return result


def _fold_map(manifest: dict[str, Any]) -> dict[str, str]:
    mapping: dict[str, str] = {}
    for fold in manifest.get("folds", []):
        fold_id = str(fold["fold"])
        for sample_id in fold.get("test_sample_ids", []):
            if sample_id in mapping:
                raise ValueError(f"Sample {sample_id} occurs in multiple test folds")
            mapping[str(sample_id)] = fold_id
    return mapping


def _prediction_ranking(row: dict[str, Any]) -> list[str]:
    ranking = row.get("ranking") or []
    values = []
    for position, item in enumerate(ranking, start=1):
        if isinstance(item, dict):
            declared_rank = item.get("rank")
            if declared_rank not in (None, "") and int(declared_rank) != position:
                raise ValueError(
                    f"Prediction ranking has rank={declared_rank} at position {position}"
                )
            values.append(str(item.get("candidate") or item.get("entity") or ""))
        else:
            values.append(str(item))
    return [value for value in values if value]


def _evaluate_method(
    prediction_path: Path,
    cases: dict[str, dict[str, Any]],
    folds: dict[str, str],
    registry: EntityRegistry,
    k_values: list[int],
    tolerance: float,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    predictions = read_jsonl(prediction_path)
    method = str(predictions[0].get("method") if predictions else prediction_path.stem)
    by_id: dict[str, dict[str, Any]] = {}
    for row in predictions:
        if str(row.get("method") or "") != method:
            raise ValueError(f"Mixed method identities in {prediction_path}")
        validate_method_identity(method, row)
        sample_id = str(row.get("sample_id") or "")
        if sample_id in by_id:
            raise ValueError(f"Duplicate prediction for {method}/{sample_id}")
        by_id[sample_id] = row
    missing = sorted(set(cases) - set(by_id))
    unexpected = sorted(set(by_id) - set(cases))
    unknown_candidates: set[str] = set()
    regression_compared = 0
    regression_mismatches: list[dict[str, Any]] = []
    evaluated: list[dict[str, Any]] = []
    error_count = 0
    empty_count = 0

    for sample_id, case in sorted(cases.items()):
        source = by_id.get(sample_id, {})
        raw_ranking = _prediction_ranking(source)
        ranking, resolutions = registry.canonicalize(raw_ranking)
        unknown_candidates.update(item.raw for item in resolutions if not item.known and item.raw)
        truth, truth_resolutions = registry.canonicalize(case["truth_entities"])
        unknown_truth = [item.raw for item in truth_resolutions if not item.known]
        if unknown_truth:
            raise ValueError(f"Unknown truth entities for {sample_id}: {unknown_truth}")
        metrics = score_ranking(ranking, truth, k_values)
        if source.get("status") == "error":
            error_count += 1
        if not ranking:
            empty_count += 1
        fold = folds.get(sample_id, "")
        if source and str(source.get("fold") or "") != fold:
            raise ValueError(
                f"Prediction fold mismatch for {method}/{sample_id}: {source.get('fold')} != {fold}"
            )
        output = {
            "dataset": case["dataset"],
            "method": method,
            "sample_id": sample_id,
            "scenario_id": case["scenario_id"],
            "replicate_id": case["replicate_id"],
            "fold": fold,
            "status": source.get("status", "missing"),
            "error": source.get("error", "") if source else "missing prediction row",
            "fault_instance_count": case["fault_instance_count"],
            "root_entity_count": case["root_entity_count"],
            "truth_entities": "|".join(truth),
            "predicted_entities": "|".join(ranking),
            "ranking_length": len(ranking),
            "class_relation": case.get("class_relation", ""),
            "temporal_relation": case.get("temporal_relation", ""),
            "interaction_relation": case.get("interaction_relation", ""),
            "request_path_relation": case.get("request_path_relation", ""),
            **metrics,
        }
        evaluated.append(output)
        for metric, old_value in (source.get("source_metrics") or {}).items():
            if metric not in metrics:
                continue
            regression_compared += 1
            difference = abs(float(old_value) - float(metrics[metric]))
            if difference > tolerance:
                regression_mismatches.append(
                    {
                        "sample_id": sample_id,
                        "metric": metric,
                        "source": float(old_value),
                        "current": float(metrics[metric]),
                        "absolute_difference": difference,
                    }
                )
    return evaluated, {
        "method": method,
        "prediction_rows": len(predictions),
        "missing_sample_ids": missing,
        "unexpected_sample_ids": unexpected,
        "error_count": error_count,
        "empty_ranking_count": empty_count,
        "unknown_candidates": sorted(unknown_candidates),
        "regression_compared_values": regression_compared,
        "regression_mismatch_count": len(regression_mismatches),
        "regression_mismatch_examples": regression_mismatches[:20],
    }


def _scope_rows(rows: list[dict[str, Any]], scope: str) -> list[dict[str, Any]]:
    if scope == "multi_entity":
        return [row for row in rows if int(row["root_entity_count"]) > 1]
    return rows


def _overall(rows: list[dict[str, Any]], metric_names: list[str]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    by_method: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        by_method[str(row["method"])].append(row)
    overall: list[dict[str, Any]] = []
    fold_rows: list[dict[str, Any]] = []
    dataset = str(rows[0]["dataset"])
    for method, method_rows in sorted(by_method.items()):
        for scope in ("all", "multi_entity"):
            selected = _scope_rows(method_rows, scope)
            pooled = _metric_summary(selected, metric_names)
            fold_summaries = []
            for fold in sorted({str(row["fold"]) for row in selected}):
                fold_selected = [row for row in selected if row["fold"] == fold]
                summary = {
                    "dataset": dataset,
                    "method": method,
                    "scope": scope,
                    "fold": fold,
                    **_metric_summary(fold_selected, metric_names),
                }
                fold_rows.append(summary)
                fold_summaries.append(summary)
            item: dict[str, Any] = {
                "dataset": dataset,
                "method": method,
                "scope": scope,
                **pooled,
            }
            for metric in metric_names:
                values = [float(row[metric]) for row in fold_summaries]
                item[f"{metric}_fold_mean"] = _mean(values)
                item[f"{metric}_fold_std"] = _std(values)
            overall.append(item)
    return overall, fold_rows


def _grouped(
    rows: list[dict[str, Any]],
    group_key: str,
    dimension: str,
    metric_names: list[str],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    groups: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        groups[(str(row["method"]), str(row.get(group_key, "")))].append(row)
    output = []
    by_fold = []
    dataset = str(rows[0]["dataset"]) if rows else ""
    for (method, group), values in sorted(groups.items()):
        fold_summaries = []
        for fold in sorted({str(row["fold"]) for row in values}):
            fold_values = [row for row in values if str(row["fold"]) == fold]
            fold_summary = {
                "dataset": dataset,
                "method": method,
                "dimension": dimension,
                "group": group,
                "fold": fold,
                **_metric_summary(fold_values, metric_names),
            }
            by_fold.append(fold_summary)
            fold_summaries.append(fold_summary)
        item = {
            "dataset": dataset,
            "method": method,
            "dimension": dimension,
            "group": group,
            "folds": len(fold_summaries),
            **_metric_summary(values, metric_names),
        }
        for metric in metric_names:
            fold_values = [float(row[metric]) for row in fold_summaries]
            item[f"{metric}_fold_mean"] = _mean(fold_values)
            item[f"{metric}_fold_std"] = _std(fold_values)
        output.append(item)
    return output, by_fold


def _detected(ranking: str, target: str, budget: int = 3) -> float:
    return float(target in ranking.split("|")[:budget])


def _rq4(
    all_rows: list[dict[str, Any]],
    cases: dict[str, dict[str, Any]],
    registry: EntityRegistry,
    pair_path: Path,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, Any]]:
    pairs = read_jsonl(pair_path)
    dataset = str(all_rows[0]["dataset"])
    pair_ids: set[str] = set()
    for pair in pairs:
        pair_id = str(pair.get("pair_id") or "")
        if not pair_id or pair_id in pair_ids:
            raise ValueError(f"Missing or duplicate RQ4 pair_id: {pair_id!r}")
        pair_ids.add(pair_id)
        single_id = str(pair.get("single_sample_id") or "")
        multi_id = str(pair.get("multi_sample_id") or "")
        if single_id not in cases or multi_id not in cases:
            raise ValueError(f"RQ4 pair {pair_id} references an unknown sample")
        target = registry.resolve(str(pair.get("target_entity") or ""))
        if not target.known:
            raise ValueError(f"RQ4 pair {pair_id} has unknown target entity")
        single_truth = set(cases[single_id]["truth_entities"])
        multi_truth = set(cases[multi_id]["truth_entities"])
        if target.entity_id not in single_truth or target.entity_id not in multi_truth:
            raise ValueError(
                f"RQ4 target {target.entity_id} is not truth in both samples for {pair_id}"
            )
    predictions = {
        (str(row["method"]), str(row["sample_id"])): str(row["predicted_entities"])
        for row in all_rows
    }
    methods = sorted({str(row["method"]) for row in all_rows})
    detail: list[dict[str, Any]] = []
    summaries: list[dict[str, Any]] = []
    for method in methods:
        for pair in pairs:
            single_key = (method, str(pair["single_sample_id"]))
            multi_key = (method, str(pair["multi_sample_id"]))
            if single_key not in predictions or multi_key not in predictions:
                continue
            target = str(pair["target_entity"])
            single = _detected(predictions[single_key], target)
            multi = _detected(predictions[multi_key], target)
            comparability_fields = {
                field: str(pair.get(field, ""))
                for field in (
                    "parameter_comparability",
                    "workload_comparability",
                    "window_comparability",
                )
            }
            fully_verified_pair = all(
                value.startswith("VERIFIED") for value in comparability_fields.values()
            )
            detail.append(
                {
                    "dataset": dataset,
                    "method": method,
                    "pair_id": pair["pair_id"],
                    "replicate_id": pair["replicate_id"],
                    "single_sample_id": pair["single_sample_id"],
                    "multi_sample_id": pair["multi_sample_id"],
                    "target_entity": target,
                    "single_detect": single,
                    "multi_detect": multi,
                    "detection_loss": single * (1.0 - multi),
                    "detection_gain": (1.0 - single) * multi,
                    **comparability_fields,
                    "fully_verified_pair": fully_verified_pair,
                }
            )
        method_rows = [row for row in detail if row["method"] == method]
        pooled = paired_detection_metrics(
            (row["single_detect"], row["multi_detect"]) for row in method_rows
        )
        replicate_metrics = []
        for replicate in sorted({str(row["replicate_id"]) for row in method_rows}):
            selected = [row for row in method_rows if row["replicate_id"] == replicate]
            replicate_metrics.append(
                {
                    "replicate_id": replicate,
                    **paired_detection_metrics(
                        (row["single_detect"], row["multi_detect"]) for row in selected
                    ),
                }
            )
        summary: dict[str, Any] = {
            "dataset": dataset,
            "method": method,
            "analysis_scope": (
                "fully_verified_pairs_primary"
                if len(method_rows) == len(pairs)
                and bool(pairs)
                and all(row["fully_verified_pair"] for row in method_rows)
                else "all_matched_pairs_provisional"
            ),
            "fully_verified_Q": sum(bool(row["fully_verified_pair"]) for row in method_rows),
            **pooled,
        }
        for metric in (
            "SingleDetect@3",
            "MultiDetect@3",
            "DetectionLoss@3",
            "DetectionGain@3",
            "PairedDrop@3",
            "MaskingRate@3",
            "EnhancementRate@3",
        ):
            values = [float(row[metric]) for row in replicate_metrics if math.isfinite(float(row[metric]))]
            summary[f"{metric}_replicate_mean"] = _mean(values)
            summary[f"{metric}_replicate_std"] = _std(values)
        summary["identity_error"] = abs(
            float(summary["PairedDrop@3"])
            - (float(summary["DetectionLoss@3"]) - float(summary["DetectionGain@3"]))
        )
        summaries.append(summary)
    comparability = defaultdict(int)
    fully_verified = 0
    for pair in pairs:
        key = "|".join(
            [
                str(pair.get("parameter_comparability", "")),
                str(pair.get("workload_comparability", "")),
                str(pair.get("window_comparability", "")),
            ]
        )
        comparability[key] += 1
        if all(
            str(pair.get(field, "")).startswith("VERIFIED")
            for field in (
                "parameter_comparability",
                "workload_comparability",
                "window_comparability",
            )
        ):
            fully_verified += 1
    return summaries, detail, {
        "pair_manifest_rows": len(pairs),
        "comparability_status_counts": dict(comparability),
        "fully_verified_pair_count": fully_verified,
        "formal_interpretation_ready": fully_verified == len(pairs) and bool(pairs),
    }


def evaluate(
    canonical_cases: Path,
    entity_registry: Path,
    fold_manifest: Path,
    predictions_dir: Path,
    output_dir: Path,
    k_values: Iterable[int] = (1, 3, 5),
    rq4_pairs: Path | None = None,
    tolerance: float = 1e-12,
) -> dict[str, Any]:
    cases_list = read_jsonl(canonical_cases)
    cases = {str(row["sample_id"]): row for row in cases_list}
    if len(cases) != len(cases_list):
        raise ValueError("Duplicate sample IDs in canonical cases")
    datasets = {str(row.get("dataset") or "") for row in cases_list}
    if len(datasets) != 1 or not next(iter(datasets)):
        raise ValueError(f"Canonical cases must contain exactly one dataset: {datasets}")
    dataset = next(iter(datasets))
    registry = EntityRegistry.load(entity_registry)
    if registry.dataset != dataset:
        raise ValueError(
            f"Entity registry dataset {registry.dataset!r} does not match {dataset!r}"
        )
    folds = _fold_map(read_json(fold_manifest))
    if set(folds) != set(cases):
        raise ValueError("Fold manifest and canonical case set differ")
    k_values = sorted({int(value) for value in k_values})
    metric_names = [
        *(f"{metric}@{k}" for k in k_values for metric in ("Hit", "Recall", "FullHit", "NDCG")),
        "Recall@R",
        "FullHit@R",
        "NDCG@R",
    ]

    all_rows: list[dict[str, Any]] = []
    audits = []
    for path in sorted(predictions_dir.glob("*.jsonl")):
        for source in read_jsonl(path):
            method = str(source.get("method") or "")
            provenance = validate_method_identity(method, source)
            if provenance and provenance["fold_manifest_sha256"] != sha256_file(fold_manifest):
                raise ValueError(f"Eadro prediction provenance refers to different frozen folds: {path}")
        rows, audit = _evaluate_method(path, cases, folds, registry, k_values, tolerance)
        all_rows.extend(rows)
        audits.append(audit)
    if not audits:
        raise FileNotFoundError(f"No prediction JSONL files under {predictions_dir}")

    output_dir.mkdir(parents=True, exist_ok=True)
    write_csv(output_dir / "per_case.csv", all_rows)
    write_jsonl(output_dir / "per_case.jsonl", all_rows)
    overall, by_fold = _overall(all_rows, metric_names)
    write_csv(output_dir / "overall.csv", overall)
    write_csv(output_dir / "by_fold.csv", by_fold)

    rq2, rq2_by_fold = _grouped(
        all_rows, "root_entity_count", "root_entity_count", metric_names
    )
    write_csv(output_dir / "rq2_by_root_entity_count.csv", rq2)
    write_csv(output_dir / "rq2_by_root_entity_count_by_fold.csv", rq2_by_fold)
    multi_rows = [row for row in all_rows if int(row["root_entity_count"]) > 1]
    rq3: list[dict[str, Any]] = []
    rq3_by_fold: list[dict[str, Any]] = []
    for dimension in (
        "class_relation",
        "interaction_relation",
        "request_path_relation",
        "temporal_relation",
    ):
        grouped, grouped_by_fold = _grouped(
            multi_rows, dimension, dimension, metric_names
        )
        rq3.extend(grouped)
        rq3_by_fold.extend(grouped_by_fold)
    write_csv(output_dir / "rq3_by_relation.csv", rq3)
    write_csv(output_dir / "rq3_by_relation_by_fold.csv", rq3_by_fold)

    rq4_audit: dict[str, Any] = {"status": "NOT_REQUESTED"}
    if rq4_pairs and rq4_pairs.exists():
        rq4_summary, rq4_detail, rq4_audit = _rq4(
            all_rows, cases, registry, rq4_pairs
        )
        write_csv(output_dir / "rq4_paired_summary.csv", rq4_summary)
        write_csv(output_dir / "rq4_paired_observations.csv", rq4_detail)

    audit = {
        "schema_version": "rootmosaic-evaluation-audit.v1",
        "dataset": dataset,
        "canonical_case_count": len(cases),
        "entity_count": len(registry.entity_ids),
        "fold_count": len(set(folds.values())),
        "method_count": len(audits),
        "methods": audits,
        "rq4": rq4_audit,
        "pooled_oof_primary": True,
        "fold_statistics_reported_separately": True,
        "metric_regression_passed": all(item["regression_mismatch_count"] == 0 for item in audits),
        "sample_coverage_passed": all(
            not item["missing_sample_ids"] and not item["unexpected_sample_ids"] for item in audits
        ),
        "entity_resolution_passed": all(not item["unknown_candidates"] for item in audits),
    }
    write_json(output_dir / "evaluation_audit.json", audit)
    return audit
