from __future__ import annotations

from .method_identity import validate_method_identity

import csv
import hashlib
import json
import re
from pathlib import Path
from typing import Any

from .entities import EntityRegistry
from .io_utils import read_json, sha256_file, write_json, write_jsonl


LEGACY_METRICS = [
    "Hit@1",
    "Recall@1",
    "FullHit@1",
    "NDCG@1",
    "Hit@3",
    "Recall@3",
    "FullHit@3",
    "NDCG@3",
    "Hit@5",
    "Recall@5",
    "FullHit@5",
    "NDCG@5",
    "Recall@R",
    "FullHit@R",
    "NDCG@R",
]


def _read_csv(path: Path) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def _split(value: str) -> list[str]:
    return [part.strip() for part in str(value or "").split("|") if part.strip()]


def _unique(values: list[str]) -> list[str]:
    return list(dict.fromkeys(values))


def _portable_path(path: Path, base: Path | None = None) -> str:
    path = path.resolve()
    anchors = [base.resolve()] if base else []
    anchors.append(Path.cwd().resolve())
    for anchor in anchors:
        try:
            return path.relative_to(anchor).as_posix()
        except ValueError:
            continue
    return path.name


def _replicate_id(sample_id: str) -> str:
    match = re.search(r"-(r\d+)-", sample_id, flags=re.IGNORECASE)
    return match.group(1).lower() if match else ""


def _entity_type(entity_id: str) -> str:
    text = entity_id.lower()
    if "mongo" in text or text.startswith("mysql"):
        return "database"
    if text in {"host", "node", "node-vm"}:
        return "host"
    return "service"


def _build_cases(canonical_csv: Path) -> list[dict[str, Any]]:
    source = [row for row in _read_csv(canonical_csv) if row.get("dataset") == "RM-TT"]
    if len(source) != 250:
        raise ValueError(f"Expected 250 RM-TT canonical cases, found {len(source)}")
    cases: list[dict[str, Any]] = []
    seen: set[str] = set()
    for row in source:
        sample_id = str(row["sample_id"])
        if sample_id in seen:
            raise ValueError(f"Duplicate canonical sample_id: {sample_id}")
        seen.add(sample_id)
        truth = _unique(_split(row.get("root_services", "")))
        root_count = int(row.get("root_service_count") or 0)
        if root_count != len(truth):
            raise ValueError(
                f"Canonical root count mismatch for {sample_id}: {root_count} != {len(truth)}"
            )
        if row.get("canonical_validation_flags"):
            raise ValueError(
                f"Unresolved canonical validation flag for {sample_id}: "
                f"{row['canonical_validation_flags']}"
            )
        cases.append(
            {
                "schema_version": "rootmosaic-canonical-case.v1",
                "label_version": row.get("schema_version") or "canonical-label.v1.0",
                "dataset": "RM-TT",
                "sample_id": sample_id,
                "scenario_id": row.get("scenario_id", ""),
                "replicate_id": _replicate_id(sample_id),
                "canonical_scope": (
                    "multi_entity" if root_count > 1 else "single_entity"
                ),
                "fault_instance_count": int(row.get("fault_instance_count") or 0),
                "root_entity_count": root_count,
                "truth_entities": truth,
                "truth_entity_types": [_entity_type(item) for item in truth],
                "class_relation": row.get("canonical_class_relation", ""),
                "temporal_relation": row.get("canonical_temporal_relation", ""),
                "interaction_relation": row.get("canonical_interaction_relation", ""),
                "request_path_relation": row.get("canonical_request_path_relation", ""),
                "root_roles": _split(row.get("canonical_root_roles", "")),
                "visibility_roles": _split(row.get("visibility_roles", "")),
                "review_status": row.get("review_status", ""),
                "review_confidence": row.get("review_confidence", ""),
            }
        )
    return sorted(cases, key=lambda item: item["sample_id"])


def _build_registry(cases: list[dict[str, Any]]) -> dict[str, Any]:
    entity_ids = sorted({entity for case in cases for entity in case["truth_entities"]})
    entities = []
    for entity_id in entity_ids:
        entities.append(
            {
                "entity_id": entity_id,
                "entity_type": _entity_type(entity_id),
                "aliases": [
                    entity_id.replace("-", "_"),
                    f"{entity_id}-api",
                    f"{entity_id}-pod",
                ],
            }
        )
    return {
        "schema_version": "rootmosaic-entity-registry.v1",
        "dataset": "RM-TT",
        "entities": entities,
    }


def _build_folds(cases: list[dict[str, Any]], source_folds: Path) -> dict[str, Any]:
    payload = read_json(source_folds)
    by_scenario: dict[str, list[str]] = {}
    for case in cases:
        by_scenario.setdefault(str(case["scenario_id"]), []).append(str(case["sample_id"]))
    all_ids = {str(case["sample_id"]) for case in cases}
    assigned: dict[str, str] = {}
    folds = []
    for item in payload.get("folds", []):
        fold_id = f"F{int(item['fold'])}"
        test_scenarios = [str(value) for value in item.get("test_slots", [])]
        train_scenarios = [str(value) for value in item.get("train_fault_slots", [])]
        test_ids = sorted(sample for scenario in test_scenarios for sample in by_scenario[scenario])
        train_ids = sorted(sample for scenario in train_scenarios for sample in by_scenario[scenario])
        for sample_id in test_ids:
            if sample_id in assigned:
                raise ValueError(f"Sample {sample_id} assigned to multiple test folds")
            assigned[sample_id] = fold_id
        folds.append(
            {
                "fold": fold_id,
                "train_scenario_ids": train_scenarios,
                "test_scenario_ids": test_scenarios,
                "train_sample_ids": train_ids,
                "test_sample_ids": test_ids,
            }
        )
    if set(assigned) != all_ids:
        missing = sorted(all_ids - set(assigned))
        raise ValueError(f"Fold manifest does not cover all RM-TT samples: {missing[:5]}")
    return {
        "schema_version": "rootmosaic-fold-manifest.v1",
        "dataset": "RM-TT",
        "grouping_policy": "scenario-level; all five replicates remain in the same fold",
        "source_manifest": _portable_path(source_folds),
        "folds": folds,
    }


def _method_names(fold_runs_root: Path, fold_ids: list[str]) -> list[str]:
    sets = []
    for fold in fold_ids:
        names = {
            path.name
            for path in (fold_runs_root / fold).iterdir()
            if path.is_dir() and (path / "per_case.csv").exists()
        }
        sets.append(names)
    return sorted(set.intersection(*sets)) if sets else []


def _float_metrics(row: dict[str, str]) -> dict[str, float]:
    result = {}
    for key in LEGACY_METRICS:
        raw = row.get(key)
        if raw in (None, ""):
            continue
        result[key] = float(raw)
    return result


def _export_predictions(
    fold_runs_root: Path,
    fold_manifest: dict[str, Any],
    case_ids: set[str],
    output_dir: Path,
) -> tuple[list[dict[str, Any]], list[Path]]:
    fold_ids = [str(item["fold"]) for item in fold_manifest["folds"]]
    expected_fold = {
        sample_id: str(item["fold"])
        for item in fold_manifest["folds"]
        for sample_id in item["test_sample_ids"]
    }
    methods = _method_names(fold_runs_root, fold_ids)
    summaries: list[dict[str, Any]] = []
    output_paths: list[Path] = []
    for method in methods:
        rows: list[dict[str, Any]] = []
        seen: set[str] = set()
        rank_lengths: list[int] = []
        error_count = 0
        empty_count = 0
        for fold in fold_ids:
            for source in _read_csv(fold_runs_root / fold / method / "per_case.csv"):
                provenance = validate_method_identity(method, source)
                sample_id = str(source.get("sample_id") or "")
                if sample_id in seen:
                    raise ValueError(f"Duplicate prediction for {method}/{sample_id}")
                if sample_id not in case_ids:
                    raise ValueError(f"Prediction references unknown RM-TT sample: {sample_id}")
                if expected_fold.get(sample_id) != fold:
                    raise ValueError(
                        f"Fold mismatch for {method}/{sample_id}: {fold} != {expected_fold.get(sample_id)}"
                    )
                seen.add(sample_id)
                candidates = _unique(_split(source.get("pred_services", "")))
                error = str(source.get("error") or "").strip()
                status = "ok"
                if error:
                    status = "error"
                    error_count += 1
                elif not candidates:
                    status = "empty"
                    empty_count += 1
                rank_lengths.append(len(candidates))
                rows.append(
                    {
                        "schema_version": "rootmosaic-prediction.v1",
                        "dataset": "RM-TT",
                        "method": method,
                        "method_provenance": provenance,
                        "source_method": source.get("source_method") or method,
                        "sample_id": sample_id,
                        "fold": fold,
                        "status": status,
                        "error": error,
                        "ranking": [
                            {"candidate": candidate, "rank": rank}
                            for rank, candidate in enumerate(candidates, start=1)
                        ],
                        "source_metrics": _float_metrics(source),
                    }
                )
        missing = sorted(case_ids - seen)
        if missing:
            raise ValueError(f"{method} is missing {len(missing)} RM-TT samples")
        path = output_dir / "official_predictions" / f"{method}.jsonl"
        write_jsonl(path, sorted(rows, key=lambda item: item["sample_id"]))
        output_paths.append(path)
        summaries.append(
            {
                "method": method,
                "sample_count": len(rows),
                "error_count": error_count,
                "empty_ranking_count": empty_count,
                "min_ranking_length": min(rank_lengths),
                "max_ranking_length": max(rank_lengths),
                "prediction_file": _portable_path(path, output_dir),
            }
        )
    return summaries, output_paths


def _export_rq4_pairs(path: Path | None, registry: EntityRegistry, output_dir: Path) -> Path | None:
    if path is None or not path.exists():
        return None
    unique: dict[tuple[str, ...], dict[str, Any]] = {}
    for row in _read_csv(path):
        target = registry.resolve(row.get("root_service", ""))
        if not target.known:
            raise ValueError(f"Unknown RQ4 target entity: {target.raw}")
        key = (
            row.get("single_sample_id", ""),
            row.get("multi_sample_id", ""),
            target.entity_id,
            row.get("fault_type", ""),
            row.get("injection_fault", ""),
            row.get("replicate_id", ""),
        )
        if key in unique:
            continue
        pair_hash = hashlib.sha1("|".join(key).encode("utf-8")).hexdigest()[:12]
        unique[key] = {
            "schema_version": "rootmosaic-rq4-pair.v1",
            "pair_id": f"rmtt-{pair_hash}",
            "dataset": "RM-TT",
            "single_sample_id": key[0],
            "multi_sample_id": key[1],
            "target_entity": key[2],
            "fault_type": key[3],
            "injection_mechanism": key[4],
            "replicate_id": key[5],
            "matching_basis": "entity+fault_type+injection_mechanism+replicate_id",
            "parameter_comparability": "NOT_VERIFIED",
            "workload_comparability": "NOT_VERIFIED",
            "window_comparability": "NOT_VERIFIED",
        }
    output_path = output_dir / "rq4_pair_manifest.jsonl"
    write_jsonl(output_path, sorted(unique.values(), key=lambda item: item["pair_id"]))
    return output_path


def prepare_rmtt(
    canonical_csv: Path,
    source_folds: Path,
    fold_runs_root: Path,
    output_dir: Path,
    rq4_observations: Path | None = None,
) -> dict[str, Any]:
    output_dir.mkdir(parents=True, exist_ok=True)
    cases = _build_cases(canonical_csv)
    cases_path = output_dir / "canonical_cases.jsonl"
    write_jsonl(cases_path, cases)

    registry_payload = _build_registry(cases)
    registry_path = output_dir / "entity_registry.json"
    write_json(registry_path, registry_payload)
    registry = EntityRegistry(registry_payload)

    folds_payload = _build_folds(cases, source_folds)
    folds_path = output_dir / "fold_manifest.json"
    write_json(folds_path, folds_payload)

    prediction_summaries, prediction_paths = _export_predictions(
        fold_runs_root,
        folds_payload,
        {str(case["sample_id"]) for case in cases},
        output_dir,
    )
    rq4_path = _export_rq4_pairs(rq4_observations, registry, output_dir)
    if rq4_path:
        with rq4_path.open("r", encoding="utf-8") as handle:
            rq4_pair_count = sum(1 for _ in handle)
    else:
        rq4_pair_count = 0
    manifest = {
        "schema_version": "rootmosaic-rmtt-export.v1",
        "dataset": "RM-TT",
        "sample_count": len(cases),
        "scenario_count": len({case["scenario_id"] for case in cases}),
        "entity_count": len(registry.entity_ids),
        "fold_count": len(folds_payload["folds"]),
        "methods": prediction_summaries,
        "rq4_pair_count": rq4_pair_count,
        "sources": {
            "canonical_csv": _portable_path(canonical_csv),
            "source_folds": _portable_path(source_folds),
            "fold_runs_root": _portable_path(fold_runs_root),
            "rq4_observations": (
                _portable_path(rq4_observations) if rq4_observations else ""
            ),
        },
        "sha256": {
            cases_path.name: sha256_file(cases_path),
            registry_path.name: sha256_file(registry_path),
            folds_path.name: sha256_file(folds_path),
            **{path.name: sha256_file(path) for path in prediction_paths},
            **({rq4_path.name: sha256_file(rq4_path)} if rq4_path else {}),
        },
    }
    write_json(output_dir / "export_manifest.json", manifest)
    return manifest
