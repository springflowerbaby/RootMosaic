from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path
from typing import Any

from .io_utils import read_jsonl, sha256_file, write_csv, write_json, write_jsonl


VOLATILE_DETAIL_KEYS = {"pod_before", "pod_after", "chaos_name"}


def _sample_index(dataset_root: Path) -> dict[str, Path]:
    index: dict[str, Path] = {}
    for path in dataset_root.rglob("metadata.json"):
        try:
            payload = json.loads(path.read_text(encoding="utf-8-sig"))
        except (OSError, json.JSONDecodeError):
            continue
        sample_id = str(payload.get("sample_id") or "")
        if sample_id:
            index[sample_id] = path.parent
    return index


def _load_sample(path: Path) -> dict[str, Any]:
    metadata = json.loads((path / "metadata.json").read_text(encoding="utf-8-sig"))
    injection_path = path / "raw" / "operations" / "fault_injection.json"
    injection = json.loads(injection_path.read_text(encoding="utf-8-sig"))
    scripts = sorted((path / "scripts").glob("*.ps1"))
    return {
        "path": path,
        "metadata": metadata,
        "injection": injection,
        "script_sha256": sha256_file(scripts[0]) if scripts else "",
    }


def _fault_record(sample: dict[str, Any], pair: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    metadata = sample["metadata"]
    matches = [
        fault
        for fault in metadata.get("faults", [])
        if str(fault.get("fault_type")) == str(pair.get("fault_type"))
        and str(fault.get("injection_fault")) == str(pair.get("injection_mechanism"))
        and str(fault.get("target_component")) == str(pair.get("target_entity"))
    ]
    if len(matches) != 1:
        raise ValueError(
            f"Expected one matching fault in {metadata.get('sample_id')}, found {len(matches)}"
        )
    fault = matches[0]
    fault_id = str(fault.get("fault_instance_id"))
    injected = [
        row
        for row in sample["injection"].get("faults", [])
        if str(row.get("slot_id", "")).endswith(f"-{fault_id}")
    ]
    if len(injected) != 1:
        raise ValueError(
            f"Expected one injection record for {metadata.get('sample_id')}/{fault_id}"
        )
    return fault, injected[0]


def _yaml_parameters(sample_path: Path, fault_id: str, mode: str) -> dict[str, str]:
    if mode not in {"network_delay", "packet_loss"}:
        return {}
    candidates = list((sample_path / "raw" / "operations").glob(f"*{fault_id}*.yaml"))
    if len(candidates) != 1:
        return {"yaml_status": f"FOUND_{len(candidates)}"}
    text = candidates[0].read_text(encoding="utf-8-sig")
    keys = ["latency", "jitter", "correlation", "loss", "direction", "mode", "action"]
    result: dict[str, str] = {}
    for key in keys:
        match = re.search(rf"(?m)^\s*{re.escape(key)}:\s*[\"']?([^\"'\r\n]+)", text)
        if match:
            result[key] = match.group(1).strip()
    return result


def _parameter_signature(
    sample: dict[str, Any], fault: dict[str, Any], injected: dict[str, Any]
) -> dict[str, Any]:
    mode = str(injected.get("mode") or "")
    details = {
        str(key): value
        for key, value in (injected.get("details") or {}).items()
        if key not in VOLATILE_DETAIL_KEYS
    }
    return {
        "fault_type": fault.get("fault_type"),
        "injection_fault": fault.get("injection_fault"),
        "mode": mode,
        "details": details,
        "chaos_parameters": _yaml_parameters(sample["path"], str(fault["fault_instance_id"]), mode),
        "collector_script_sha256": sample["script_sha256"],
    }


def _during(metadata: dict[str, Any]) -> dict[str, Any]:
    return metadata.get("observation_stages", {}).get("during_fault", {})


def _declared_stage_seconds(sample: dict[str, Any]) -> float | None:
    scripts = sorted((sample["path"] / "scripts").glob("*.ps1"))
    if not scripts:
        return None
    text = scripts[0].read_text(encoding="utf-8-sig")
    match = re.search(r"\[int\]\$StageSeconds\s*=\s*([0-9.]+)", text)
    return float(match.group(1)) if match else None


def audit_rmtt_rq4(
    pair_manifest: Path, dataset_root: Path, output_dir: Path
) -> dict[str, Any]:
    pairs = read_jsonl(pair_manifest)
    index = _sample_index(dataset_root)
    cache: dict[str, dict[str, Any]] = {}

    def sample(sample_id: str) -> dict[str, Any]:
        if sample_id not in index:
            raise ValueError(f"Missing RM-TT sample directory: {sample_id}")
        if sample_id not in cache:
            cache[sample_id] = _load_sample(index[sample_id])
        return cache[sample_id]

    audited: list[dict[str, Any]] = []
    for pair in pairs:
        single = sample(str(pair["single_sample_id"]))
        multi = sample(str(pair["multi_sample_id"]))
        sfault, sinjected = _fault_record(single, pair)
        mfault, minjected = _fault_record(multi, pair)
        ssig = _parameter_signature(single, sfault, sinjected)
        msig = _parameter_signature(multi, mfault, minjected)
        parameter_status = "VERIFIED_EQUAL" if ssig == msig else "MISMATCH"

        smeta, mmeta = single["metadata"], multi["metadata"]
        sduring, mduring = _during(smeta), _during(mmeta)
        sprobes = list(smeta.get("workload_probes") or [])
        mprobes = list(mmeta.get("workload_probes") or [])
        poll_equal = sduring.get("poll_interval_seconds") == mduring.get("poll_interval_seconds")
        workload_status = (
            "VERIFIED_CONFIG_EQUAL"
            if sprobes == mprobes
            and single["script_sha256"] == multi["script_sha256"]
            and poll_equal
            and smeta.get("topology_version") == mmeta.get("topology_version")
            else "MISMATCH"
        )

        sseconds = float(sduring.get("window_seconds") or 0.0)
        mseconds = float(mduring.get("window_seconds") or 0.0)
        single_declared = _declared_stage_seconds(single)
        multi_declared = _declared_stage_seconds(multi)
        window_delta = abs(sseconds - mseconds)
        same_declared_window = (
            single_declared is not None
            and single_declared == multi_declared
            and 0.9 * single_declared <= sseconds <= 1.1 * single_declared
            and 0.9 * multi_declared <= mseconds <= 1.1 * multi_declared
        )
        window_status = "VERIFIED_CONFIG_EQUAL" if same_declared_window else "MISMATCH"
        formal_ready = (
            parameter_status == "VERIFIED_EQUAL"
            and workload_status == "VERIFIED_CONFIG_EQUAL"
            and window_status == "VERIFIED_CONFIG_EQUAL"
        )
        updated = {
            **pair,
            "parameter_comparability": parameter_status,
            "workload_comparability": workload_status,
            "window_comparability": window_status,
            "single_mechanism_parameters": ssig,
            "multi_mechanism_parameters": msig,
            "single_during_window_seconds": sseconds,
            "multi_during_window_seconds": mseconds,
            "window_delta_seconds": window_delta,
            "single_declared_stage_seconds": single_declared,
            "multi_declared_stage_seconds": multi_declared,
            "workload_evidence": {
                "probe_profile_equal": sprobes == mprobes,
                "collector_script_equal": single["script_sha256"] == multi["script_sha256"],
                "poll_interval_equal": poll_equal,
                "topology_version_equal": smeta.get("topology_version") == mmeta.get("topology_version"),
                "exact_request_sequence_required": False,
            },
            "formal_comparability_ready": formal_ready,
        }
        audited.append(updated)

    def count(field: str) -> dict[str, int]:
        result: dict[str, int] = {}
        for row in audited:
            value = str(row[field])
            result[value] = result.get(value, 0) + 1
        return result

    ready = sum(bool(row["formal_comparability_ready"]) for row in audited)
    audit = {
        "schema_version": "rootmosaic-rq4-comparability-audit.v1",
        "dataset": "RM-TT",
        "pair_count": len(audited),
        "parameter_status_counts": count("parameter_comparability"),
        "workload_status_counts": count("workload_comparability"),
        "window_status_counts": count("window_comparability"),
        "formal_comparability_ready_count": ready,
        "formal_comparability_not_ready_count": len(audited) - ready,
        "decision": "KEEP" if ready == len(audited) else "SELECTIVE_REVIEW",
        "criteria": {
            "parameters": "same fault identity, durable injection parameters, Chaos YAML parameters, and collector script",
            "workload": "same declared probe profile, collector script, polling interval, and topology version",
            "window": "same declared 300-second stage; actual closed-loop completion remains within 10% of the declared duration",
            "request_sequence": "exact equality is not required because execution is closed-loop and outcomes affect throughput",
        },
        "source_pair_manifest": str(pair_manifest.resolve()),
        "source_pair_manifest_sha256": sha256_file(pair_manifest),
    }
    output_dir.mkdir(parents=True, exist_ok=True)
    write_jsonl(output_dir / "rmtt_rq4_pair_audit.jsonl", audited)
    write_jsonl(
        output_dir / "rmtt_rq4_primary_pairs.jsonl",
        [row for row in audited if row["formal_comparability_ready"]],
    )
    write_csv(
        output_dir / "rmtt_rq4_pair_audit.csv",
        [
            {
                "pair_id": row["pair_id"],
                "single_sample_id": row["single_sample_id"],
                "multi_sample_id": row["multi_sample_id"],
                "target_entity": row["target_entity"],
                "fault_type": row["fault_type"],
                "injection_mechanism": row["injection_mechanism"],
                "parameter_comparability": row["parameter_comparability"],
                "workload_comparability": row["workload_comparability"],
                "window_comparability": row["window_comparability"],
                "window_delta_seconds": row["window_delta_seconds"],
                "formal_comparability_ready": row["formal_comparability_ready"],
            }
            for row in audited
        ],
    )
    write_json(output_dir / "rmtt_rq4_comparability_audit.json", audit)
    return audit


WORKLOAD_ARGUMENTS = {
    "item",
    "poll",
    "deep",
    "carriers",
    "catalog-direct-base",
    "inventory-direct-base",
    "cart-user-token",
    "user-token",
}


def _wrapper_signature(sample_path: Path) -> dict[str, Any]:
    scripts = sorted((sample_path / "scripts").glob("*.ps1"))
    if len(scripts) != 1:
        return {"script_count": len(scripts)}
    text = scripts[0].read_text(encoding="utf-8-sig")
    arguments: dict[str, Any] = {}
    for key, value in re.findall(r"--([a-z0-9-]+)(?:=([^\s]+))?", text, flags=re.I):
        if key in WORKLOAD_ARGUMENTS:
            arguments[key] = value if value else True
    runner = re.search(r"python\s+([^\s]+)", text, flags=re.I)
    return {"runner": runner.group(1) if runner else "", "arguments": arguments}


def audit_rmrs_rq4(
    pair_manifest: Path, dataset_root: Path, output_dir: Path
) -> dict[str, Any]:
    pairs = read_jsonl(pair_manifest)
    index = _sample_index(dataset_root)
    audited: list[dict[str, Any]] = []
    for pair in pairs:
        single_path = index.get(str(pair["single_sample_id"]))
        multi_path = index.get(str(pair["multi_sample_id"]))
        if single_path is None or multi_path is None:
            raise ValueError(f"Missing RM-RS samples for pair {pair['pair_id']}")
        ssig = _wrapper_signature(single_path)
        msig = _wrapper_signature(multi_path)
        workload_status = "VERIFIED_CONFIG_EQUAL" if ssig == msig else "MISMATCH"
        parameter_status = str(pair.get("parameter_comparability") or "NOT_VERIFIED")
        window_status = str(pair.get("window_comparability") or "NOT_VERIFIED")
        if parameter_status == "MISMATCH":
            disposition = "EXCLUDE_OR_RECOLLECT_PARAMETER_MATCHED"
        elif workload_status == "MISMATCH":
            disposition = "RECOLLECT_MATCHED_ATOMIC_WORKLOAD"
        elif window_status != "VERIFIED_EQUAL":
            disposition = "SELECTIVE_REINFERENCE_EQUAL_WINDOW"
        else:
            disposition = "KEEP_EXISTING_RQ4"
        audited.append(
            {
                **pair,
                "workload_comparability": workload_status,
                "single_workload_signature": ssig,
                "multi_workload_signature": msig,
                "disposition": disposition,
            }
        )

    counts: dict[str, int] = {}
    for row in audited:
        value = str(row["disposition"])
        counts[value] = counts.get(value, 0) + 1
    audit = {
        "schema_version": "rootmosaic-rq4-comparability-audit.v1",
        "dataset": "RM-RS",
        "pair_count": len(audited),
        "disposition_counts": counts,
        "formal_comparability_ready_count": counts.get("KEEP_EXISTING_RQ4", 0),
        "decision": "KEEP_AS_EXPLORATORY_PENDING_MATCHED_WORKLOAD",
        "workload_signature_fields": sorted(WORKLOAD_ARGUMENTS),
        "source_pair_manifest": str(pair_manifest.resolve()),
        "source_pair_manifest_sha256": sha256_file(pair_manifest),
    }
    output_dir.mkdir(parents=True, exist_ok=True)
    write_jsonl(output_dir / "rmrs_rq4_pair_audit.jsonl", audited)
    write_csv(
        output_dir / "rmrs_rq4_pair_audit.csv",
        [
            {
                "pair_id": row["pair_id"],
                "single_sample_id": row["single_sample_id"],
                "multi_sample_id": row["multi_sample_id"],
                "target_entity": row["target_entity"],
                "fault_type": row["fault_type"],
                "parameter_comparability": row["parameter_comparability"],
                "workload_comparability": row["workload_comparability"],
                "window_comparability": row["window_comparability"],
                "disposition": row["disposition"],
            }
            for row in audited
        ],
    )
    write_json(output_dir / "rmrs_rq4_comparability_audit.json", audit)
    return audit
