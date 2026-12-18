from __future__ import annotations

import argparse
import csv
import json
import math
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path

from mrcbench_common import canonical_service, discover_cases, parse_time_to_seconds


API_FEATS = ["count", "mean", "q60", "q70", "q80", "q90", "q95", "max"]
POD_METRICS = {
    "CpuUsage(m)": ("container_cpu_usage_cores", 1000.0),
    "MemoryUsage(Mi)": ("container_memory_usage_bytes", 1 / 1048576),
    "NetworkReceiveBytes": ("container_network_receive_bytes_rate", 1.0),
    "NetworkTransmitBytes": ("container_network_transmit_bytes_rate", 1.0),
}
POD_FEATS = list(POD_METRICS)
TRAIN_DATE = datetime(2026, 1, 1)
TEST_DATE = datetime(2026, 1, 2)


def trace_service(value: str) -> str:
    service = canonical_service(value)
    return {"recommendation-agent": "rec-agent"}.get(service, service)


def write_csv(path: Path, fields: list[str], rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def quantile(values: list[float], fraction: float) -> float:
    if not values:
        return 0.0
    index = fraction * (len(values) - 1)
    low = math.floor(index)
    high = math.ceil(index)
    return values[low] * (high - index) + values[high] * (index - low) if high != low else values[low]


def read_window(case, stage: str, minute: int, services: list[str]) -> tuple[list[dict], list[dict], set[tuple[str, str]], dict]:
    manifest = json.loads((case.case_dir / "raw" / "metrics" / "manifest.json").read_text(encoding="utf-8"))
    start = parse_time_to_seconds(manifest["stage_windows"][stage]["window_start_at"])
    stop = start + 60 * (minute + 1)
    start += 60 * minute
    metrics: dict[str, dict[str, list[float]]] = defaultdict(lambda: defaultdict(list))
    with (case.case_dir / "eval" / "data.csv").open(encoding="utf-8-sig", newline="") as stream:
        for row in csv.DictReader(stream):
            timestamp = float(row["time"])
            if not start <= timestamp < stop:
                continue
            for key, raw in row.items():
                if "__" not in key or not raw:
                    continue
                service, metric = key.split("__", 1)
                service = canonical_service(service)
                if service not in services:
                    continue
                try:
                    value = float(raw)
                except ValueError:
                    continue
                if math.isfinite(value):
                    metrics[service][metric].append(value)

    spans: dict[str, list[float]] = defaultdict(list)
    span_services: dict[str, str] = {}
    parents: list[tuple[str, str]] = []
    trace_file = case.case_dir / "raw" / "traces_calltree" / f"{stage}_traces.jsonl"
    if trace_file.exists():
        with trace_file.open(encoding="utf-8-sig") as stream:
            for line in stream:
                if not line.strip():
                    continue
                row = json.loads(line)
                try:
                    timestamp = parse_time_to_seconds(row["timestamp"])
                    duration = float(row["duration_ms"])
                except (KeyError, TypeError, ValueError):
                    continue
                if not start <= timestamp < stop or not math.isfinite(duration):
                    continue
                service = trace_service(row.get("service", ""))
                if service not in services:
                    continue
                spans[service].append(duration)
                span_id = str(row.get("span_id") or "")
                parent_id = str(row.get("parent_span_id") or "")
                if span_id:
                    span_services[span_id] = service
                if parent_id:
                    parents.append((parent_id, service))

    edges = {(span_services[parent], child) for parent, child in parents if parent in span_services and span_services[parent] != child}
    api_rows = []
    pod_rows = []
    for index, service in enumerate(services):
        durations = sorted(spans[service])
        api_rows.append({
            "node_id": index,
            "count": len(durations),
            "mean": sum(durations) / len(durations) if durations else 0.0,
            "q60": quantile(durations, .60),
            "q70": quantile(durations, .70),
            "q80": quantile(durations, .80),
            "q90": quantile(durations, .90),
            "q95": quantile(durations, .95),
            "max": durations[-1] if durations else 0.0,
        })
        pod = {"node_id": index}
        for name, (source, scale) in POD_METRICS.items():
            values = metrics[service][source]
            pod[name] = sum(values) / len(values) * scale if values else 0.0
        pod_rows.append(pod)
    audit = {"metric_services": sum(bool(metrics[service]) for service in services), "trace_services": sum(bool(spans[service]) for service in services)}
    return api_rows, pod_rows, edges, audit


def cached_window(case, stage: str, minute: int, services: list[str], cache_dir: Path):
    path = cache_dir / case.sample_id / f"{stage}_{minute}.json"
    if path.exists():
        api, pod, edges, audit = json.loads(path.read_text(encoding="utf-8"))
        return api, pod, {tuple(edge) for edge in edges}, audit
    result = read_window(case, stage, minute, services)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps([result[0], result[1], sorted(result[2]), result[3]]), encoding="utf-8")
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description="Build fold-isolated, observed RM-RS input for original CauseLens.")
    parser.add_argument("--fold-manifest", type=Path, required=True)
    parser.add_argument("--fold", type=int, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--cache-dir", type=Path, default=None)
    args = parser.parse_args()

    manifest = json.loads(args.fold_manifest.read_text(encoding="utf-8"))
    fold = next(item for item in manifest["folds"] if int(item["fold"]) == args.fold)
    train_ids = set(fold["train_sample_ids"])
    test_ids = set(fold["test_sample_ids"])
    cases = {case.sample_id: case for case in discover_cases(Path(manifest["dataset_root"]), min_roots=1)}
    if (train_ids | test_ids) - cases.keys():
        raise ValueError("Fold contains sample IDs absent from the dataset")
    example = cases[sorted(cases)[0]]
    with (example.case_dir / "eval" / "data.csv").open(encoding="utf-8-sig", newline="") as stream:
        services = sorted({canonical_service(key.split("__", 1)[0]) for key in next(csv.reader(stream)) if "__" in key})

    output = args.output_dir.resolve()
    cache_dir = (args.cache_dir or output.parent / "causelens_feature_cache").resolve()
    graph = output / "graph"
    node_rows = [
        {"node_id": i, "node_name": f"{service}-{kind}", "node_type": kind}
        for kind in ("api", "pod") for i, service in enumerate(services)
    ]
    write_csv(graph / "graph_nodes.csv", ["node_id", "node_name", "node_type"], node_rows)

    prepared = []
    observed_edges: set[tuple[str, str]] = set()
    for stage, sample_ids in (("train", sorted(train_ids)), ("test", sorted(test_ids))):
        for index, sample_id in enumerate(sample_ids):
            case = cases[sample_id]
            samples = [cached_window(case, "pre_fault", 0, services, cache_dir)] if stage == "train" else [cached_window(case, "during_fault", minute, services, cache_dir) for minute in (0, 1)]
            if stage == "train":
                observed_edges.update(samples[0][2])
            prepared.append((stage, index, case, samples))
            if (index + 1) % 25 == 0 or index + 1 == len(sample_ids):
                print(f"[causelens-prepare F{args.fold} {stage} {index + 1}/{len(sample_ids)}]", flush=True)

    service_index = {service: index for index, service in enumerate(services)}
    edge_rows = [{"src": service_index[src], "dst": service_index[dst], "edge_type": "api2api"}
                 for src, dst in sorted(observed_edges) if src in service_index and dst in service_index]
    edge_rows += [{"src": i, "dst": i, "edge_type": "pod2api"} for i in range(len(services))]
    if not observed_edges:
        raise ValueError("No cross-service edges found in training traces")
    write_csv(graph / "graph_edges.csv", ["src", "dst", "edge_type"], edge_rows)
    edge_features = [{"src": row["src"], "dst": row["dst"], "etype": row["edge_type"], "count": 1.0} for row in edge_rows]

    split_rows = []
    truth_rows = []
    groundtruth_rows = []
    audit_rows = []
    for stage, index, case, samples in prepared:
        base = TRAIN_DATE + timedelta(minutes=index) if stage == "train" else TEST_DATE + timedelta(minutes=3 * index)
        if stage == "test":
            timestamp = int(base.timestamp())
            split_rows.append({"timestamp": timestamp})
            truth_rows.append({"timestamp": timestamp, "sample_id": case.sample_id, "truth_services": list(case.root_services), "root_count": case.root_count,
                               "answer_type": case.answer_type, "fault_category": case.category, "composition_type": case.composition,
                               "interaction_pattern": case.interaction, "path_relation": case.path_relation})
            groundtruth_rows.append({"timestamp": timestamp, "level": "service", "cmdb_id": case.root_services[0], "failure_type": "mrcbench_multi"})
        for offset, (api_rows, pod_rows, _, audit) in enumerate(samples):
            current = base + timedelta(minutes=offset)
            if stage == "train":
                split_rows.append({"timestamp": int(current.timestamp())})
            date = current.strftime("%Y-%m-%d")
            name = current.strftime("%Y-%m-%d %H-%M-00")
            write_csv(graph / "feats" / date / "api" / f"api_feats_{name}.csv", ["node_id", *API_FEATS], api_rows)
            write_csv(graph / "feats" / date / "pod" / f"pod_feats_{name}.csv", ["node_id", *POD_FEATS], pod_rows)
            write_csv(graph / "feats" / date / "edge" / f"edge_feats_{name}.csv", ["src", "dst", "etype", "count"], edge_features)
            audit_rows.append({"sample_id": case.sample_id, "stage": stage, "minute": offset, **audit})

    write_csv(output / "groundtruth_csv" / "groundtruth-k8s-1-2026-01-02.csv",
              ["timestamp", "level", "cmdb_id", "failure_type"], groundtruth_rows)
    (output / "trainticket_2024_split.json").write_text(json.dumps({"test": split_rows}, indent=2), encoding="utf-8")
    (output / "mrcbench_truth.json").write_text(json.dumps({"services": services, "test": truth_rows}, indent=2), encoding="utf-8")
    (output / "audit.json").write_text(json.dumps({"fold": args.fold, "source": "eval metrics and raw traces_calltree", "training_graph_source": "observed_training_traces",
                                                  "train_samples": len(train_ids), "test_samples": len(test_ids), "cross_service_edges": len(observed_edges),
                                                  "window_audit": audit_rows}, indent=2), encoding="utf-8")
    print(json.dumps({"graph": str(graph), "train": len(train_ids), "test": len(test_ids), "services": len(services), "cross_service_edges": len(observed_edges)}))


if __name__ == "__main__":
    main()
