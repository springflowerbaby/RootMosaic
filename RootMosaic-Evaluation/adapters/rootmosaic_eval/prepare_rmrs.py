from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

from .entities import EntityRegistry
from .method_identity import validate_method_identity
from .io_utils import sha256_file, write_json, write_jsonl
from .prepare_rmtt import (
    LEGACY_METRICS,
    _float_metrics,
    _portable_path,
    _read_csv,
    _replicate_id,
    _split,
    _unique,
)


EXPECTED_METHODS = [
    "baro",
    "causelens",
    "circa",
    "diagfusion",
    "dycause",
    "e_diagnosis",
    "eadro",
    "lagrca",
    "microrank",
    "nezha",
    "rcd",
    "tracerca",
]


def _canonical_entity(value: str) -> str:
    text = str(value or "").strip().lower().replace("_", "-")
    aliases = {
        "mysql-items-lock": "mysql",
        "mysql-items": "mysql",
        "mysql:items": "mysql",
        "node": "host",
        "node-vm": "host",
        "node.vm": "host",
        "recommendation-agent": "rec-agent",
        "recommendationagent": "rec-agent",
        "recagent": "rec-agent",
    }
    return aliases.get(text, text)


def _entity_type(entity_id: str) -> str:
    if entity_id == "mysql":
        return "database"
    if entity_id == "host":
        return "host"
    return "service"


def _build_cases(canonical_csv: Path) -> list[dict[str, Any]]:
    source = [row for row in _read_csv(canonical_csv) if row.get("dataset") == "RM-RS"]
    if len(source) != 255:
        raise ValueError(f"Expected 255 RM-RS canonical cases, found {len(source)}")
    cases: list[dict[str, Any]] = []
    seen: set[str] = set()
    for row in source:
        sample_id = str(row["sample_id"])
        if sample_id in seen:
            raise ValueError(f"Duplicate canonical sample_id: {sample_id}")
        seen.add(sample_id)
        truth = _unique([_canonical_entity(value) for value in _split(row.get("root_services", ""))])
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
                "dataset": "RM-RS",
                "sample_id": sample_id,
                "scenario_id": row.get("scenario_id", ""),
                "replicate_id": _replicate_id(sample_id),
                "canonical_scope": "multi_entity" if root_count > 1 else "single_entity",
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
    special_aliases = {
        "mysql": ["mysql_items_lock", "mysql-items-lock", "mysql_items", "mysql:items"],
        "host": ["node", "node-vm", "node.vm"],
        "rec-agent": ["rec_agent", "recagent", "recommendation-agent", "recommendationagent"],
    }
    entities = []
    for entity_id in entity_ids:
        aliases = [
            entity_id.replace("-", "_"),
            f"{entity_id}_service",
            f"{entity_id}_api",
            f"{entity_id}-service",
            f"{entity_id}-api",
            *special_aliases.get(entity_id, []),
        ]
        entities.append(
            {
                "entity_id": entity_id,
                "entity_type": _entity_type(entity_id),
                "aliases": _unique(aliases),
            }
        )
    return {
        "schema_version": "rootmosaic-entity-registry.v1",
        "dataset": "RM-RS",
        "entities": entities,
    }


def _build_folds(cases: list[dict[str, Any]], fold_source: Path) -> dict[str, Any]:
    rows = _read_csv(fold_source)
    case_ids = {str(case["sample_id"]) for case in cases}
    source_ids = {str(row.get("sample_id") or "") for row in rows}
    if source_ids != case_ids:
        raise ValueError("RM-RS fold source and canonical case set differ")
    sample_fold = {str(row["sample_id"]): str(row.get("fold_id") or row.get("fold") or "") for row in rows}
    if any(not value for value in sample_fold.values()):
        raise ValueError("RM-RS fold source contains empty fold IDs")
    by_scenario: dict[str, set[str]] = {}
    case_by_id = {str(case["sample_id"]): case for case in cases}
    for sample_id, fold in sample_fold.items():
        scenario = str(case_by_id[sample_id]["scenario_id"])
        by_scenario.setdefault(scenario, set()).add(fold)
    split = {key: sorted(value) for key, value in by_scenario.items() if len(value) != 1}
    if split:
        raise ValueError(f"RM-RS scenarios split across folds: {split}")
    folds = []
    for fold_id in sorted(set(sample_fold.values())):
        test_ids = sorted(sample_id for sample_id, fold in sample_fold.items() if fold == fold_id)
        folds.append(
            {
                "fold": fold_id,
                "test_scenario_ids": sorted({str(case_by_id[item]["scenario_id"]) for item in test_ids}),
                "test_sample_ids": test_ids,
            }
        )
    return {
        "schema_version": "rootmosaic-fold-manifest.v1",
        "dataset": "RM-RS",
        "grouping_policy": "scenario-level; all five replicates remain in the same fold",
        "source_manifest": _portable_path(fold_source),
        "folds": folds,
    }


def _export_prediction(
    method: str,
    source_path: Path,
    fold_by_sample: dict[str, str],
    output_dir: Path,
) -> tuple[dict[str, Any], Path]:
    rows = _read_csv(source_path)
    case_ids = set(fold_by_sample)
    source_ids = [str(row.get("sample_id") or "") for row in rows]
    if len(source_ids) != len(set(source_ids)):
        raise ValueError(f"Duplicate sample IDs in {method}: {source_path}")
    if set(source_ids) != case_ids:
        raise ValueError(f"Prediction set for {method} differs from the 255 canonical cases")
    output = []
    error_count = 0
    empty_count = 0
    lengths = []
    for source in rows:
        provenance = validate_method_identity(method, source)
        sample_id = str(source["sample_id"])
        candidates = _unique(_split(source.get("pred_services", "")))
        error = str(source.get("error") or "").strip()
        status = "error" if error else ("empty" if not candidates else "ok")
        error_count += int(bool(error))
        empty_count += int(not candidates)
        lengths.append(len(candidates))
        declared_fold = str(source.get("fold_id") or source.get("fold") or "")
        if declared_fold and declared_fold != fold_by_sample[sample_id]:
            raise ValueError(f"Fold mismatch for {method}/{sample_id}")
        output.append(
            {
                "schema_version": "rootmosaic-prediction.v1",
                "dataset": "RM-RS",
                "method": method,
                "method_provenance": provenance,
                "source_method": source.get("source_method") or source.get("method") or method,
                "sample_id": sample_id,
                "fold": fold_by_sample[sample_id],
                "status": status,
                "error": error,
                "ranking": [
                    {"candidate": candidate, "rank": rank}
                    for rank, candidate in enumerate(candidates, start=1)
                ],
                "source_metrics": _float_metrics(source),
            }
        )
    path = output_dir / "official_predictions" / f"{method}.jsonl"
    write_jsonl(path, sorted(output, key=lambda item: item["sample_id"]))
    summary = {
        "method": method,
        "sample_count": len(output),
        "error_count": error_count,
        "empty_ranking_count": empty_count,
        "min_ranking_length": min(lengths),
        "max_ranking_length": max(lengths),
        "prediction_file": _portable_path(path, output_dir),
        "source_file": _portable_path(source_path),
    }
    return summary, path


def _metadata_index(dataset_root: Path) -> dict[str, dict[str, Any]]:
    result = {}
    for path in dataset_root.rglob("metadata.json"):
        payload = json.loads(path.read_text(encoding="utf-8"))
        sample_id = str(payload.get("sample_id") or "")
        if not sample_id:
            continue
        if sample_id in result:
            raise ValueError(f"Duplicate metadata for {sample_id}")
        payload["_source_path"] = str(path)
        result[sample_id] = payload
    return result


def _component(metadata: dict[str, Any], target: str, fault_type: str, mechanism: str) -> dict[str, Any]:
    matches = []
    for fault in metadata.get("faults") or []:
        truth = fault.get("component_ground_truth") or fault
        entity = _canonical_entity(str(truth.get("target_component") or truth.get("target_container") or ""))
        if (
            entity == target
            and str(truth.get("fault_type") or "") == fault_type
            and str(truth.get("injection_fault") or "") == mechanism
        ):
            matches.append(truth)
    if len(matches) != 1:
        raise ValueError(
            f"Expected one matching component in {metadata.get('sample_id')}, found {len(matches)}"
        )
    return matches[0]


def _during_window(metadata: dict[str, Any]) -> tuple[float | None, float | None]:
    stage = (metadata.get("observation_stages") or {}).get("during_fault") or {}
    seconds = stage.get("window_seconds")
    poll = stage.get("poll_interval_seconds")
    return (
        float(seconds) if seconds not in (None, "") else None,
        float(poll) if poll not in (None, "") else None,
    )


def _mechanism_parameters(fault_type: str, intensity: Any) -> dict[str, Any] | None:
    if not isinstance(intensity, dict):
        return None
    fields_by_fault = {
        "db_table_lock": ("lock_table", "mode", "hold_sec", "gap_sec", "conns", "injection_vehicle"),
        "dependency_latency": ("env_key", "env_value", "env_value_ref", "delay_ms", "injection_vehicle"),
        "host_cpu_saturation": ("workers", "load", "scope", "injection_vehicle"),
        "network_delay": ("delay_ms", "jitter_ms", "direction", "scope"),
        "network_loss": ("loss_pct", "loss_pct_ref", "direction", "scope"),
        "runtime_exception": ("env_key", "env_value", "injection_vehicle"),
        "service_cpu_saturation": ("workers", "load", "scope"),
        "service_unavailable": ("action",),
    }
    fields = fields_by_fault.get(fault_type)
    if fields is None:
        return {
            key: value
            for key, value in intensity.items()
            if key not in {"window", "window_role", "staggered_role", "masking_role"}
        }
    return {key: intensity[key] for key in fields if key in intensity}


def _export_rq4_pairs(
    pair_catalog: Path,
    dataset_root: Path,
    registry: EntityRegistry,
    case_ids: set[str],
    output_dir: Path,
) -> tuple[Path, dict[str, Any]]:
    metadata = _metadata_index(dataset_root)
    if set(metadata) != case_ids:
        raise ValueError(
            f"Metadata coverage differs from canonical cases: metadata={len(metadata)}, cases={len(case_ids)}"
        )
    pairs = []
    status_counts: dict[str, int] = {}
    for row in _read_csv(pair_catalog):
        if str(row.get("paired") or "").lower() != "true":
            continue
        single_id = str(row["atomic_sample_id"])
        multi_id = str(row["multi_sample_id"])
        target_resolution = registry.resolve(str(row.get("root_service") or ""))
        if not target_resolution.known:
            raise ValueError(f"Unknown RQ4 target: {row.get('root_service')}")
        target = target_resolution.entity_id
        fault_type = str(row.get("fault_type") or "")
        mechanism = str(row.get("injection_fault") or "")
        single_component = _component(metadata[single_id], target, fault_type, mechanism)
        multi_component = _component(metadata[multi_id], target, fault_type, mechanism)
        single_intensity = single_component.get("intensity")
        multi_intensity = multi_component.get("intensity")
        single_parameters = _mechanism_parameters(fault_type, single_intensity)
        multi_parameters = _mechanism_parameters(fault_type, multi_intensity)
        if single_parameters is None or multi_parameters is None:
            parameter_status = "NOT_VERIFIED"
        elif single_parameters == multi_parameters:
            parameter_status = "VERIFIED_EQUAL"
        else:
            parameter_status = "MISMATCH"
        single_window, single_poll = _during_window(metadata[single_id])
        multi_window, multi_poll = _during_window(metadata[multi_id])
        if single_window is None or multi_window is None:
            window_status = "NOT_VERIFIED"
        elif abs(single_window - multi_window) <= 1.0 and single_poll == multi_poll:
            window_status = "VERIFIED_EQUAL"
        else:
            window_status = "MISMATCH"
        single_config = metadata[single_id].get("config") or {}
        multi_config = metadata[multi_id].get("config") or {}
        workload_evidence = {
            "system_equal": metadata[single_id].get("system") == metadata[multi_id].get("system"),
            "carrier_item_equal": single_config.get("carrier_item") == multi_config.get("carrier_item"),
            "poll_interval_equal": single_poll == multi_poll,
        }
        # No immutable workload-profile identifier or full request schedule is
        # recorded, so matching a few fields is insufficient for VERIFIED_EQUAL.
        workload_status = "NOT_VERIFIED"
        combination = "|".join([parameter_status, workload_status, window_status])
        status_counts[combination] = status_counts.get(combination, 0) + 1
        pair_key = "|".join([single_id, multi_id, target, fault_type, mechanism])
        pair_hash = hashlib.sha1(pair_key.encode("utf-8")).hexdigest()[:12]
        pairs.append(
            {
                "schema_version": "rootmosaic-rq4-pair.v1",
                "pair_id": f"rmrs-{pair_hash}",
                "dataset": "RM-RS",
                "single_sample_id": single_id,
                "multi_sample_id": multi_id,
                "target_entity": target,
                "fault_type": fault_type,
                "injection_mechanism": mechanism,
                "replicate_id": f"r{row.get('replicate')}",
                "matching_basis": "entity+fault_type+injection_mechanism+replicate_id",
                "parameter_comparability": parameter_status,
                "workload_comparability": workload_status,
                "window_comparability": window_status,
                "single_intensity": single_intensity,
                "multi_intensity": multi_intensity,
                "single_mechanism_parameters": single_parameters,
                "multi_mechanism_parameters": multi_parameters,
                "single_during_window_seconds": single_window,
                "multi_during_window_seconds": multi_window,
                "single_poll_interval_seconds": single_poll,
                "multi_poll_interval_seconds": multi_poll,
                "workload_evidence": workload_evidence,
            }
        )
    path = output_dir / "rq4_pair_manifest.jsonl"
    write_jsonl(path, sorted(pairs, key=lambda item: item["pair_id"]))
    return path, {
        "pair_count": len(pairs),
        "comparability_status_counts": status_counts,
        "fully_verified_pair_count": sum(
            1
            for pair in pairs
            if all(
                str(pair[key]).startswith("VERIFIED")
                for key in (
                    "parameter_comparability",
                    "workload_comparability",
                    "window_comparability",
                )
            )
        ),
    }


def prepare_rmrs(
    canonical_csv: Path,
    fold_source: Path,
    prediction_specs: dict[str, Path],
    pair_catalog: Path,
    dataset_root: Path,
    output_dir: Path,
) -> dict[str, Any]:
    output_dir.mkdir(parents=True, exist_ok=True)
    cases = _build_cases(canonical_csv)
    cases_path = output_dir / "canonical_cases.jsonl"
    write_jsonl(cases_path, cases)
    registry_payload = _build_registry(cases)
    registry_path = output_dir / "entity_registry.json"
    write_json(registry_path, registry_payload)
    registry = EntityRegistry(registry_payload)
    folds_payload = _build_folds(cases, fold_source)
    folds_path = output_dir / "fold_manifest.json"
    write_json(folds_path, folds_payload)
    fold_by_sample = {
        sample_id: str(fold["fold"])
        for fold in folds_payload["folds"]
        for sample_id in fold["test_sample_ids"]
    }
    prediction_summaries = []
    prediction_paths = []
    for method, path in sorted(prediction_specs.items()):
        summary, output_path = _export_prediction(method, path, fold_by_sample, output_dir)
        prediction_summaries.append(summary)
        prediction_paths.append(output_path)
    rq4_path, rq4_audit = _export_rq4_pairs(
        pair_catalog,
        dataset_root,
        registry,
        set(fold_by_sample),
        output_dir,
    )
    present = sorted(prediction_specs)
    missing = sorted(set(EXPECTED_METHODS) - set(present))
    manifest = {
        "schema_version": "rootmosaic-rmrs-export.v1",
        "dataset": "RM-RS",
        "sample_count": len(cases),
        "scenario_count": len({case["scenario_id"] for case in cases}),
        "root_entity_count_distribution": {
            str(count): sum(1 for case in cases if case["root_entity_count"] == count)
            for count in (1, 2, 3)
        },
        "entity_count": len(registry.entity_ids),
        "fold_count": len(folds_payload["folds"]),
        "present_methods": present,
        "missing_methods": missing,
        "complete_official_prediction_set": not missing,
        "methods": prediction_summaries,
        "rq4": rq4_audit,
        "sources": {
            "canonical_csv": _portable_path(canonical_csv),
            "fold_source": _portable_path(fold_source),
            "pair_catalog": _portable_path(pair_catalog),
            "dataset_root": _portable_path(dataset_root),
        },
        "sha256": {
            cases_path.name: sha256_file(cases_path),
            registry_path.name: sha256_file(registry_path),
            folds_path.name: sha256_file(folds_path),
            rq4_path.name: sha256_file(rq4_path),
            **{path.name: sha256_file(path) for path in prediction_paths},
        },
    }
    write_json(output_dir / "export_manifest.json", manifest)
    return manifest
