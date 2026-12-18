from __future__ import annotations

import argparse
from collections import defaultdict
import csv
import json
import math
import pickle
import subprocess
from datetime import datetime
from pathlib import Path

from mrcbench_common import (
    canonical_service,
    case_inject_time,
    discover_cases,
    filter_cases_by_sample_ids,
    load_sample_ids,
    observed_service,
    parse_time_to_seconds,
)


API_FEATS = ["count", "mean", "q60", "q70", "q80", "q90", "q95", "max"]
POD_FEATS = [
    "CpuUsage(m)",
    "CpuUsageRate(%)",
    "MemoryUsage(Mi)",
    "MemoryUsageRate(%)",
    "SyscallRead",
    "SyscallWrite",
    "NetworkReceiveBytes",
    "NetworkTransmitBytes",
]
SOURCE_METRICS = [
    "request_duration_ms",
    "http_server_p95_ms",
    "request_success",
    "http_server_request_count",
    "container_cpu_usage_cores",
    "container_memory_usage_bytes",
    "container_network_receive_packets_rate",
    "container_network_transmit_packets_rate",
    "container_network_receive_bytes_rate",
    "container_network_transmit_bytes_rate",
]


def load_selected_metric_series(case) -> dict[str, list[list[float]]]:
    path = case.case_dir / "raw" / "metrics" / "metrics_v2.jsonl"
    command = ["rg", "--no-line-number", "--fixed-strings"]
    for metric in SOURCE_METRICS:
        command.extend(["-e", f'"metric":"{metric}"'])
    command.append(str(path))

    buckets: dict[tuple[str, str, int], list[float]] = defaultdict(list)
    process = subprocess.Popen(command, stdout=subprocess.PIPE, text=True, encoding="utf-8")
    assert process.stdout is not None
    try:
        for line in process.stdout:
            row = json.loads(line)
            service = canonical_service(observed_service(row))
            metric = str(row.get("metric") or "value").strip()
            try:
                value = float(row["value"])
                timestamp = parse_time_to_seconds(str(row["timestamp"]))
            except (KeyError, TypeError, ValueError):
                continue
            if service and math.isfinite(value):
                buckets[(service, metric, timestamp)].append(value)
    finally:
        process.stdout.close()
        return_code = process.wait()
    if return_code not in (0, 1):
        raise subprocess.CalledProcessError(return_code, command)

    series: dict[str, list[list[float]]] = defaultdict(list)
    for (service, metric, timestamp), values in sorted(buckets.items()):
        series[f"{service}__{metric}"].append([timestamp, sum(values) / len(values)])
    return dict(series)


def minute_ts(seconds: int) -> int:
    return seconds // 60 * 60


def ts_to_date(seconds: int) -> str:
    return datetime.fromtimestamp(seconds).strftime("%Y-%m-%d")


def ts_to_file_time(seconds: int) -> str:
    return datetime.fromtimestamp(seconds).strftime("%Y-%m-%d %H-%M-00")


def split_metric_key(key: str) -> tuple[str, str]:
    return key.split("__", 1) if "__" in key else (key, "value")


def rows_from_case(series: dict[str, list[list[float]]], services: list[str]) -> tuple[list[dict], list[dict]]:
    service_metric = {service: {} for service in services}
    for key, values in series.items():
        service, metric = split_metric_key(key)
        service = canonical_service(service)
        if service not in service_metric or not values:
            continue
        vals = [float(item[1]) for item in values]
        service_metric[service][metric] = sum(vals) / len(vals)

    api_rows = []
    pod_rows = []
    for idx, service in enumerate(services):
        m = service_metric.get(service, {})
        latency = float(m.get("request_duration_ms", m.get("http_server_p95_ms", 0.0)))
        success = float(m.get("request_success", 1.0))
        count = float(m.get("http_server_request_count", 1.0))
        api_rows.append(
            {
                "node_id": idx,
                "count": count,
                "mean": latency,
                "q60": latency,
                "q70": latency,
                "q80": latency,
                "q90": latency,
                "q95": latency,
                "max": latency,
            }
        )
        cpu = float(m.get("container_cpu_usage_cores", 0.0)) * 1000.0
        mem = float(m.get("container_memory_usage_bytes", 0.0)) / (1024.0 * 1024.0)
        pod_rows.append(
            {
                "node_id": idx,
                "CpuUsage(m)": cpu,
                "CpuUsageRate(%)": cpu / 10.0,
                "MemoryUsage(Mi)": mem,
                "MemoryUsageRate(%)": mem / 10.0,
                "SyscallRead": float(m.get("container_network_receive_packets_rate", 0.0)),
                "SyscallWrite": float(m.get("container_network_transmit_packets_rate", 0.0)),
                "NetworkReceiveBytes": float(m.get("container_network_receive_bytes_rate", 0.0)),
                "NetworkTransmitBytes": float(m.get("container_network_transmit_bytes_rate", 0.0)),
            }
        )
        if success < 1.0:
            api_rows[-1]["max"] += (1.0 - success) * 1000.0
    return api_rows, pod_rows


def write_table(path: Path, rows: list[dict], fieldnames: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as fw:
        writer = csv.DictWriter(fw, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def main() -> None:
    parser = argparse.ArgumentParser(description="Prepare a CauseLens-native graph directory for MRCBench.")
    parser.add_argument("--mrcbench-root", default="MRCBench/Recshop")
    parser.add_argument("--output-dir", default="MRCBench/causelens_graph")
    parser.add_argument("--min-roots", type=int, default=1)
    parser.add_argument("--max-cases", type=int, default=None)
    parser.add_argument("--include-sample-ids", default=None)
    parser.add_argument("--train-date", default="2026-07-07")
    parser.add_argument("--series-cache-dir", type=Path, default=None)
    args = parser.parse_args()

    cases = discover_cases(Path(args.mrcbench_root), min_roots=args.min_roots, max_cases=args.max_cases)
    cases = filter_cases_by_sample_ids(cases, load_sample_ids(Path(args.include_sample_ids)) if args.include_sample_ids else None)
    if not cases:
        raise RuntimeError("No MRCBench cases found.")

    cache_dir = args.series_cache_dir or (Path(args.output_dir).parent / ".series_cache")
    cache_dir.mkdir(parents=True, exist_ok=True)
    series_cache = {}
    for index, case in enumerate(cases, start=1):
        cache_path = cache_dir / f"{case.sample_id}.pkl"
        if cache_path.exists():
            with cache_path.open("rb") as fr:
                series_cache[case.sample_id] = pickle.load(fr)
        else:
            series_cache[case.sample_id] = load_selected_metric_series(case)
            with cache_path.open("wb") as fw:
                pickle.dump(series_cache[case.sample_id], fw)
        if index % 10 == 0 or index == len(cases):
            print(f"[prepare {index}/{len(cases)}] {case.sample_id}", flush=True)

    services = sorted(
        {
            canonical_service(service)
            for case in cases
            for key in series_cache[case.sample_id]
            for service in [split_metric_key(key)[0]]
        }
    )
    out = Path(args.output_dir)
    out.mkdir(parents=True, exist_ok=True)

    node_rows = []
    for idx, service in enumerate(services):
        node_rows.append({"node_id": idx, "node_name": f"{service}-api", "node_type": "api"})
    for idx, service in enumerate(services):
        node_rows.append({"node_id": idx, "node_name": f"{service}-pod", "node_type": "pod"})
    write_table(out / "graph_nodes.csv", node_rows, ["node_id", "node_name", "node_type"])

    edge_rows = []
    for idx, _ in enumerate(services):
        edge_rows.append({"src": idx, "dst": idx, "edge_type": "api2api"})
        edge_rows.append({"src": idx, "dst": idx, "edge_type": "pod2api"})
    write_table(out / "graph_edges.csv", edge_rows, ["src", "dst", "edge_type"])

    gt_by_date: dict[str, list[dict]] = {}
    split_test = []
    train_seconds = int(datetime.fromisoformat(args.train_date).timestamp())

    for case in cases:
        inject = minute_ts(case_inject_time(case))
        date = ts_to_date(inject)
        api_rows, pod_rows = rows_from_case(series_cache[case.sample_id], services)
        time_name = ts_to_file_time(inject)
        write_table(out / "feats" / date / "api" / f"api_feats_{time_name}.csv", api_rows, ["node_id"] + API_FEATS)
        write_table(out / "feats" / date / "pod" / f"pod_feats_{time_name}.csv", pod_rows, ["node_id"] + POD_FEATS)
        edge_feat = [{"src": row["src"], "dst": row["dst"], "etype": row["edge_type"], "count": 1.0} for row in edge_rows]
        write_table(out / "feats" / date / "edge" / f"edge_feats_{time_name}.csv", edge_feat, ["src", "dst", "etype", "count"])

        truth = next((canonical_service(s) for s in case.root_services if canonical_service(s) in services), "")
        if not truth and case.root_services:
            truth = canonical_service(case.root_services[0])
        gt_by_date.setdefault(date, []).append(
            {
                "timestamp": inject,
                "level": "service",
                "cmdb_id": truth,
                "failure_type": "mrcbench_multi",
            }
        )
        split_test.append(
            {
                "timestamp": inject,
                "sample_id": case.sample_id,
                "truth_services": list(case.root_services),
                "root_count": case.root_count,
                "answer_type": case.answer_type,
                "fault_category": case.category,
                "composition_type": case.composition,
                "interaction_pattern": case.interaction,
                "path_relation": case.path_relation,
            }
        )

    # One normal training minute with zero-ish baseline files; missing minutes remain zero by CauseLens' loader.
    train_api = [{"node_id": idx, **{feat: 0.0 for feat in API_FEATS}} for idx in range(len(services))]
    train_pod = [{"node_id": idx, **{feat: 0.0 for feat in POD_FEATS}} for idx in range(len(services))]
    train_time = ts_to_file_time(train_seconds)
    write_table(out / "feats" / args.train_date / "api" / f"api_feats_{train_time}.csv", train_api, ["node_id"] + API_FEATS)
    write_table(out / "feats" / args.train_date / "pod" / f"pod_feats_{train_time}.csv", train_pod, ["node_id"] + POD_FEATS)
    edge_feat = [{"src": row["src"], "dst": row["dst"], "etype": row["edge_type"], "count": 1.0} for row in edge_rows]
    write_table(out / "feats" / args.train_date / "edge" / f"edge_feats_{train_time}.csv", edge_feat, ["src", "dst", "etype", "count"])

    gt_root = out.parent / "groundtruth_csv"
    for date, rows in gt_by_date.items():
        write_table(gt_root / f"groundtruth-k8s-1-{date}.csv", rows, ["timestamp", "level", "cmdb_id", "failure_type"])

    (out.parent / "mrcbench_truth.json").write_text(
        json.dumps({"services": services, "test": split_test}, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    (out.parent / "trainticket_2024_split.json").write_text(
        json.dumps({"test": [{"timestamp": item["timestamp"]} for item in split_test]}, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )

    dates = sorted(gt_by_date)
    print(json.dumps({"output_dir": str(out), "cases": len(cases), "services": len(services), "test_dates": dates}, indent=2))


if __name__ == "__main__":
    main()
