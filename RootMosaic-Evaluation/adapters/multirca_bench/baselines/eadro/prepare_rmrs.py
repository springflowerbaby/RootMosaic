"""Build provenance checked Eadro tensors from the RM-RS raw telemetry.

RM-RS does not ship the RM-TT ``index.jsonl`` layout, so this adapter reads the
accepted traditional case directories directly.  It keeps the real metrics,
span latencies and captured log producers separate and creates one pre-fault
normal window for each training case; no test labels are used in features.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path
from urllib.parse import urlparse

import numpy as np

from .runner import MODALITIES, read_json, sha256

METRICS = [
    "request_duration_ms", "request_success", "http_status_code",
    "container_cpu_usage_cores", "container_cpu_throttled_seconds_rate",
    "container_cpu_throttled_periods_rate", "container_memory_usage_bytes",
    "container_network_receive_dropped_rate", "container_network_transmit_dropped_rate",
]
LENGTH, BIN_SECONDS, DURATION, EVENT_NUM = 60, 5, 300, 65
# RM-RS's candidate registry is fixed across cases and modalities.  The raw
# producers use slightly different names (for example ``backend_api`` in
# spans and ``backend`` in logs), normalized below by ``canonical_service``.
RMRS_SERVICES = [
    "backend", "cart", "catalog", "catalog-gw", "checkout", "inventory",
    "mysql", "order", "pricing", "rec-agent", "recommendation-agent",
    "review-query", "sasrec", "search", "user",
]


def stamp(value: str) -> float:
    text = str(value).strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    # Python's datetime parser accepts microseconds only; RM-RS log lines can
    # carry nanosecond precision.  Truncate excess fractional digits without
    # changing the event's window assignment.
    match = re.search(r"\.(\d+)([+-]\d\d:\d\d)$", text)
    if match and len(match.group(1)) > 6:
        text = text[:match.start(1)] + match.group(1)[:6] + match.group(2)
    return datetime.fromisoformat(text).timestamp()


def write_json(path: Path, value) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding="utf-8")


def artifact(path: Path) -> dict:
    return {"path": str(path.resolve()), "sha256": sha256(path)}


def canonical_service(value: str) -> str:
    text = str(value or "").strip().lower()
    if text.endswith("_service"):
        text = text[:-8]
    aliases = {
        "mysql-items-lock": "mysql", "mysql_items_lock": "mysql",
        "backend-api": "backend", "sasrec-api": "sasrec",
        "recommendation-agent": "rec-agent", "review-query": "review-query",
    }
    return aliases.get(text, text.replace("_", "-"))


def sample_rows(root: Path, frozen: dict) -> list[dict]:
    expected = {sid for fold in frozen["folds"] for sid in fold["test_sample_ids"]}
    rows = []
    for gt in root.rglob("groundtruth.json"):
        truth = read_json(gt)
        sid = str(truth.get("sample_id") or "")
        if sid not in expected:
            continue
        metadata = read_json(gt.with_name("metadata.json"))
        rows.append({
            "sample_id": sid,
            "scenario_id": re.sub(r"-k8s-v\\d+-formal-r\\d+-\\d{14}$", "", sid),
            "case_dir": gt.parent,
            "truth_entities": [canonical_service(x) for x in truth.get("root_cause_services", [])],
            "metadata": metadata,
        })
    if {r["sample_id"] for r in rows} != expected:
        raise ValueError("RM-RS case directories do not match the frozen fold manifest")
    return rows


def parse_metric_tensor(row: dict, phase: str, start: float, entities: list[str]) -> np.ndarray:
    idx = {name: i for i, name in enumerate(entities)}
    midx = {name: i for i, name in enumerate(METRICS)}
    sums = np.zeros((len(entities), LENGTH, len(METRICS)), dtype=np.float64)
    counts = np.zeros_like(sums, dtype=np.int32)
    path = row["case_dir"] / "raw/metrics/metrics_v2.jsonl"
    with path.open(encoding="utf-8-sig") as handle:
        for line in handle:
            if not line.strip():
                continue
            item = json.loads(line)
            if item.get("stage") != phase or item.get("metric") not in midx:
                continue
            service = canonical_service(item.get("service"))
            if service not in idx:
                continue
            try:
                value = float(item["value"])
                t = stamp(item["timestamp"]) - start
            except (KeyError, TypeError, ValueError):
                continue
            if not np.isfinite(value) or not 0 <= t < DURATION:
                continue
            n, b, m = idx[service], int(t // BIN_SECONDS), midx[item["metric"]]
            sums[n, b, m] += value
            counts[n, b, m] += 1
    return np.divide(sums, counts, out=np.full_like(sums, np.nan), where=counts > 0).astype(np.float32)


def parse_trace_tensor(row: dict, phase: str, start: float, entities: list[str]) -> tuple[np.ndarray, set[tuple[str, str]]]:
    idx = {name: i for i, name in enumerate(entities)}
    sums = np.zeros((len(entities), LENGTH, 1), dtype=np.float64)
    counts = np.zeros_like(sums, dtype=np.int32)
    edges: set[tuple[str, str]] = set()
    path = row["case_dir"] / "raw/traces" / f"{phase}_traces.jsonl"
    spans = {}
    by_trace = defaultdict(list)
    with path.open(encoding="utf-8-sig") as handle:
        for line in handle:
            if not line.strip():
                continue
            item = json.loads(line)
            service = canonical_service(item.get("service"))
            if service not in idx:
                continue
            try:
                t = stamp(item.get("start_time") or item["timestamp"]) - start
                value = float(item["duration_ms"])
            except (KeyError, TypeError, ValueError):
                continue
            if not np.isfinite(value) or value < 0 or not 0 <= t < DURATION:
                continue
            n, b = idx[service], int(t // BIN_SECONDS)
            sums[n, b, 0] += value
            counts[n, b, 0] += 1
            span_id = str(item.get("span_id") or "")
            trace_id = str(item.get("trace_id") or "")
            spans[(trace_id, span_id)] = service
            by_trace[trace_id].append((t, service, str(item.get("parent_span_id") or "")))
    for trace_spans in by_trace.values():
        for _, service, parent in trace_spans:
            parent_service = next((v for (tid, sid), v in spans.items() if sid == parent), None)
            if parent_service and parent_service != service:
                edges.add((parent_service, service))
        ordered = sorted(trace_spans)
        for left, right in zip(ordered, ordered[1:]):
            if left[1] != right[1]:
                edges.add((left[1], right[1]))
    edges |= parse_calltree_edges(row, phase, entities)
    return np.divide(sums, counts, out=np.full_like(sums, np.nan), where=counts > 0).astype(np.float32), edges


def parse_calltree_edges(row: dict, phase: str, entities: list[str]) -> set[tuple[str, str]]:
    idx = {name: i for i, name in enumerate(entities)}
    edges: set[tuple[str, str]] = set()
    # RM-RS's flat span projection omits cross-service child relations.  Its
    # paired calltree stream preserves request targets, so recover observed
    # service dependencies from HTTP destinations and explicit MySQL spans.
    calltree = row["case_dir"] / "raw/traces_calltree" / f"{phase}_traces.jsonl"
    if calltree.exists():
        with calltree.open(encoding="utf-8-sig") as handle:
            for line in handle:
                if not line.strip():
                    continue
                item = json.loads(line)
                source = canonical_service(item.get("service"))
                if source not in idx:
                    continue
                tags = {str(tag.get("key")): tag.get("value") for tag in item.get("tags", [])}
                destination = ""
                url = tags.get("http.url") or tags.get("url.full")
                if url:
                    destination = canonical_service(urlparse(str(url)).hostname or "")
                db_system = str(tags.get("db.system") or "").lower()
                peer_port = str(tags.get("net.peer.port") or "")
                if db_system in {"mysql", "mariadb"} or peer_port == "3306":
                    destination = "mysql"
                if destination in idx and destination != source:
                    edges.add((source, destination))
    return edges


def parse_logs(row: dict, phase: str, start: float, entities: list[str]) -> tuple[list[list], list[dict]]:
    idx = {name: i for i, name in enumerate(entities)}
    events, sources = [], []
    manifest = read_json(row["case_dir"] / "raw/logs/manifest.json")
    for item in manifest.get("files", []):
        if item.get("stage") != phase:
            continue
        service = canonical_service(item.get("service"))
        if service not in idx:
            continue
        path = row["case_dir"] / item["artifact"]
        sources.append(artifact(path))
        with path.open(encoding="utf-8-sig", errors="replace") as handle:
            for line in handle:
                parts = line.rstrip("\r\n").split(" ", 1)
                if len(parts) != 2:
                    continue
                try:
                    t = stamp(parts[0]) - start
                except ValueError:
                    continue
                if 0 <= t < DURATION and parts[1].strip():
                    message = re.sub(r"\\b\\d+(?:\\.\\d+)*\\b", "<NUM>", parts[1].strip())
                    events.append([idx[service], t, message])
    return events, sources


def extract(row: dict, entities: list[str], out: Path, reuse_raw: bool = False) -> dict:
    sid = row["sample_id"]
    metadata = row["metadata"]
    stages = metadata["observation_stages"]
    records = {}
    all_edges = set()
    for name, phase in (("normal", "pre_fault"), ("fault", "during_fault")):
        start = stamp(stages[phase]["window_start_at"])
        path = out / "raw" / f"{sid}__{name}.npz"
        if reuse_raw and path.exists():
            with np.load(path) as saved:
                metrics, traces = saved["metrics"], saved["traces"]
            edges = parse_calltree_edges(row, phase, entities)
        else:
            metrics = parse_metric_tensor(row, phase, start, entities)
            traces, edges = parse_trace_tensor(row, phase, start, entities)
        events, log_sources = parse_logs(row, phase, start, entities)
        if not metrics.any() or not traces.any() or not events:
            raise ValueError(f"{sid}/{phase}: an entire modality has no usable observations")
        if not (reuse_raw and path.exists()):
            path.parent.mkdir(parents=True, exist_ok=True)
            np.savez_compressed(path, metrics=metrics, traces=traces)
        records[name] = dict(path=path, events=events, log_sources=log_sources,
                             metric_path=row["case_dir"] / "raw/metrics/metrics_v2.jsonl",
                             trace_path=row["case_dir"] / "raw/traces" / f"{phase}_traces.jsonl",
                             calltree_path=row["case_dir"] / "raw/traces_calltree" / f"{phase}_traces.jsonl")
        all_edges |= edges
    return dict(row=row, records=records, edges=all_edges)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--dataset-root", type=Path, required=True)
    p.add_argument("--fold-manifest", type=Path, required=True)
    p.add_argument("--output-dir", type=Path, required=True)
    p.add_argument("--hawkes-python", type=Path, required=True)
    p.add_argument("--hawkes-deps", type=Path, required=True)
    p.add_argument("--workers", type=int, default=4)
    p.add_argument("--resume", action="store_true")
    args = p.parse_args()
    if args.output_dir.exists() and any(args.output_dir.iterdir()) and not args.resume:
        raise FileExistsError("Use a new Eadro feature directory")
    args.output_dir.mkdir(parents=True, exist_ok=args.resume)
    frozen = read_json(args.fold_manifest)
    rows = sample_rows(args.dataset_root, frozen)
    # Do not derive candidates from per-case labels.  Keep the full fixed
    # service registry even when a service is absent from a particular fold.
    entities = sorted({"host"} | {canonical_service(x) for x in RMRS_SERVICES})
    registry = {"schema_version": "rootmosaic-entity-registry.v1", "dataset": "RM-RS",
                "entities": [{"entity_id": e, "entity_type": "host" if e == "host" else ("database" if e == "mysql" else "service"), "aliases": [e, e.replace("-", "_"), f"{e}_service"]} for e in entities]}
    registry_path = args.output_dir / "entity_registry.json"
    write_json(registry_path, registry)
    extracted = [extract(row, entities, args.output_dir, args.resume) for row in rows]
    by_id = {x["row"]["sample_id"]: x for x in extracted}
    # Build fold-local Hawkes templates and standardized tensors via the tested worker.
    import subprocess, os
    prepared_folds = []
    for fold in frozen["folds"]:
        fid = str(fold["fold"])
        test_ids = set(fold["test_sample_ids"])
        train_rows = [x for x in extracted if x["row"]["sample_id"] not in test_ids]
        fit_rows = [x for x in train_rows if len(x["row"]["truth_entities"]) <= 1]
        template_counts = Counter(
            message
            for x in train_rows
            for name in ("normal", "fault")
            for _, _, message in x["records"][name]["events"]
        )
        templates = [message for message, _ in sorted(template_counts.items(), key=lambda item: (-item[1], item[0]))[:EVENT_NUM]]
        template_ids = {message: i for i, message in enumerate(templates)}
        means, scales = {}, {}
        for key in ("metrics", "traces"):
            stack = np.stack([np.load(x["records"]["fault"]["path"])[key] for x in fit_rows])
            mask = np.isfinite(stack)
            count = mask.sum(axis=(0, 2))
            mean = np.divide(np.where(mask, stack, 0).sum(axis=(0, 2)), count, out=np.zeros_like(count, dtype=np.float64), where=count > 0)
            centered = np.where(mask, stack - mean[None, :, None, :], 0)
            scale = np.sqrt(np.divide((centered ** 2).sum(axis=(0, 2)), count, out=np.zeros_like(mean), where=count > 0))
            scale[scale < 1e-8] = 1
            means[key], scales[key] = mean, scale
        fold_dir = args.output_dir / fid
        fold_dir.mkdir(exist_ok=args.resume)
        jobs, event_cache = [], {}
        for x in extracted:
            for name in ("normal", "fault"):
                rec = x["records"][name]
                events = [
                    [node, template_ids[message], timestamp]
                    for node, timestamp, message in rec["events"]
                    if message in template_ids
                ]
                job_out = fold_dir / f"{x['row']['sample_id']}__{name}.hawkes.npy"
                jobs.append({"sample_id": x["row"]["sample_id"], "name": name, "events": events, "output": str(job_out.resolve())})
                event_cache[(x["row"]["sample_id"], name)] = rec
        job_file = fold_dir / "hawkes_jobs.json"
        write_json(job_file, {"node_num": len(entities), "event_num": EVENT_NUM, "duration": DURATION, "jobs": jobs})
        env = dict(os.environ); env["PYTHONPATH"] = str(args.hawkes_deps.resolve())
        subprocess.run([str(args.hawkes_python), str(Path(__file__).with_name("hawkes_worker.py")), "--jobs", str(job_file)], env=env, check=True)
        prepared = {}
        for x in extracted:
            sid = x["row"]["sample_id"]
            names = ("normal", "fault")
            for name in names:
                rec = x["records"][name]
                with np.load(rec["path"]) as raw:
                    metrics = np.where(np.isfinite((raw["metrics"] - means["metrics"][:, None, :]) / scales["metrics"][:, None, :]), (raw["metrics"] - means["metrics"][:, None, :]) / scales["metrics"][:, None, :], 0).astype(np.float32)
                    traces = np.where(np.isfinite((raw["traces"] - means["traces"][:, None, :]) / scales["traces"][:, None, :]), (raw["traces"] - means["traces"][:, None, :]) / scales["traces"][:, None, :], 0).astype(np.float32)
                out_path = fold_dir / f"{sid}__{name}.npz"
                np.savez_compressed(out_path, metrics=metrics, traces=traces, logs=np.load(fold_dir / f"{sid}__{name}.hawkes.npy").astype(np.float32))
                prepared[(sid, name)] = artifact(out_path)
        train, test = [], []
        source_artifacts = {k: [] for k in MODALITIES}
        for x in extracted:
            sid = x["row"]["sample_id"]
            if sid in test_ids:
                test.append({"sample_id": sid, "scenario_id": x["row"]["scenario_id"], "truth_entities": x["row"]["truth_entities"], "features": prepared[(sid, "fault")]})
            else:
                train.extend([
                    {"sample_id": sid + "__normal", "scenario_id": x["row"]["scenario_id"], "truth_entities": [], "features": prepared[(sid, "normal")]},
                    {"sample_id": sid, "scenario_id": x["row"]["scenario_id"], "truth_entities": x["row"]["truth_entities"], "features": prepared[(sid, "fault")]},
                ])
            source_artifacts["metrics"].append(artifact(x["records"]["fault"]["metric_path"]))
            source_artifacts["traces"].append(artifact(x["records"]["fault"]["trace_path"]))
            if x["records"]["fault"]["calltree_path"].exists():
                source_artifacts["traces"].append(artifact(x["records"]["fault"]["calltree_path"]))
            source_artifacts["logs"].extend(x["records"]["fault"]["log_sources"])
        edges = set()
        for x in train_rows:
            edges |= {(entities.index(a), entities.index(b)) for a, b in x["edges"] if a in entities and b in entities and a != b}
        if not edges:
            raise ValueError(f"No observed training trace dependency edges for {fid}")
        prep_artifact = fold_dir / "preprocessing.json"
        write_json(prep_artifact, {"fit_sample_ids": [r["sample_id"] for r in train if len(r["truth_entities"]) <= 1], "fit_policy": "single_root_only", "log_encoder": "HawkesADM4", "log_templates": templates, "log_template_fit_sample_ids": [r["row"]["sample_id"] for r in train_rows], "trace_feature": "span_latency", "grid_seconds": BIN_SECONDS, "duration_seconds": DURATION, "metrics": METRICS})
        graph_artifact = fold_dir / "observed_trace_graph.json"
        write_json(graph_artifact, {"source": "observed_training_traces", "edges": sorted([list(edge) for edge in edges]), "entities": entities})
        prepared_folds.append({"fold": fid, "train": train, "test": test, "edges": [[a for a, _ in sorted(edges)], [b for _, b in sorted(edges)]], "graph_source": "observed_training_traces", "graph_artifact": artifact(graph_artifact), "source_artifacts": source_artifacts, "preprocessing": {"log_encoder": "HawkesADM4", "trace_feature": "span_latency", "fit_policy": "single_root_only", "fit_sample_ids": [r["sample_id"] for r in train if len(r["truth_entities"]) <= 1], "artifact": artifact(prep_artifact)}})
    manifest = {"schema_version": "rootmosaic-eadro-input.v1", "dataset": "RM-RS", "fold_manifest_sha256": sha256(args.fold_manifest), "entities": entities, "candidate_source": "frozen_entity_registry", "entity_registry": artifact(registry_path), "length": LENGTH, "metric_num": len(METRICS), "event_num": EVENT_NUM, "modalities": MODALITIES, "folds": prepared_folds}
    write_json(args.output_dir / "input_manifest.json", manifest)


if __name__ == "__main__":
    main()
