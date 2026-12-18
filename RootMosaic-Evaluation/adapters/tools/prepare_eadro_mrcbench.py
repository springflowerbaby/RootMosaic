from __future__ import annotations

import argparse
import json
import pickle
import random
import string
from pathlib import Path

import numpy as np

from mrcbench_common import canonical_service, discover_cases, load_service_metric_series


DEFAULT_METRICS = [
    "request_duration_ms",
    "request_success",
    "http_status_code",
    "container_cpu_usage_cores",
    "container_cpu_throttled_seconds_rate",
    "container_memory_usage_bytes",
    "container_network_receive_dropped_rate",
    "container_network_transmit_dropped_rate",
    "http_server_p95_ms",
    "http_server_5xx_count",
    "proxy_read_timeout_ms",
    "proxy_retry_enabled",
]

_IDS: set[str] = set()


def chunk_id() -> str:
    alphabet = string.ascii_letters + string.digits
    while True:
        value = "".join(random.sample(alphabet, 8))
        if value not in _IDS:
            _IDS.add(value)
            return value


def z_scale(arr: np.ndarray) -> np.ndarray:
    arr = arr.astype(np.float32, copy=False)
    return (arr - arr.mean()) / (arr.std() + 1e-8)


def split_metric_key(key: str) -> tuple[str, str]:
    if "__" in key:
        return key.split("__", 1)
    return key, "value"


def build_chunk(case, services: list[str], metrics: list[str], target_len: int):
    series = load_service_metric_series(case)
    service_to_idx = {name: idx for idx, name in enumerate(services)}
    metric_to_idx = {name: idx for idx, name in enumerate(metrics)}
    node_num = len(services)
    metric_num = len(metrics)

    data = np.zeros((node_num, target_len, metric_num), dtype=np.float32)
    traces = np.zeros((node_num, target_len, 2), dtype=np.float32)
    logs = np.zeros((node_num, 1), dtype=np.float32)

    for key, values in series.items():
        service, metric = split_metric_key(key)
        service = canonical_service(service)
        if service not in service_to_idx or metric not in metric_to_idx:
            continue
        vals = np.array([float(item[1]) for item in values[:target_len]], dtype=np.float32)
        if vals.shape[0] < target_len:
            vals = np.pad(vals, (0, target_len - vals.shape[0]), mode="edge" if vals.shape[0] else "constant")
        sidx = service_to_idx[service]
        midx = metric_to_idx[metric]
        data[sidx, :, midx] = vals
        if metric in {"request_duration_ms", "http_server_p95_ms"}:
            traces[sidx, :, 0] = vals
        if metric in {"http_server_5xx_count", "request_success"}:
            logs[sidx, 0] += float(np.nanmean(vals))

    for i in range(node_num):
        for j in range(metric_num):
            data[i, :, j] = z_scale(data[i, :, j])
        traces[i, :, 0] = z_scale(traces[i, :, 0])

    culprit = -1
    for service in case.root_services:
        canon = canonical_service(service)
        if canon in service_to_idx:
            culprit = service_to_idx[canon]
            break

    return {
        "logs": logs.astype(np.float32, copy=False),
        "metrics": data.astype(np.float32, copy=False),
        "traces": traces.astype(np.float32, copy=False),
        "culprit": int(culprit),
        "source_scenario": case.sample_id,
        "truth_services": list(case.root_services),
    }


def main() -> None:
    raise RuntimeError("Retired Eadro path: proxy modalities / unverified provenance. Use python -m multirca_bench.baselines.eadro.runner; see docs/eadro-correction.md.")
    parser = argparse.ArgumentParser(description="Prepare MRCBench cases for original Eadro.")
    parser.add_argument("--mrcbench-root", default="MRCBench/Recshop")
    parser.add_argument("--eadro-root", default="Eadro-main")
    parser.add_argument("--output-name", default="MRCBENCH_RQ2")
    parser.add_argument("--min-roots", type=int, default=1)
    parser.add_argument("--max-cases", type=int, default=None)
    parser.add_argument("--train-ratio", type=float, default=0.7)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--target-len", type=int, default=None)
    parser.add_argument("--metrics", nargs="*", default=DEFAULT_METRICS)
    args = parser.parse_args()

    cases = discover_cases(Path(args.mrcbench_root), min_roots=args.min_roots, max_cases=args.max_cases)
    if not cases:
        raise RuntimeError("No MRCBench cases found.")

    services = sorted(
        {
            canonical_service(service)
            for case in cases
            for key in load_service_metric_series(case).keys()
            for service in [split_metric_key(key)[0]]
        }
    )

    if args.target_len is not None:
        target_len = int(args.target_len)
    else:
        lengths = []
        for case in cases:
            series = load_service_metric_series(case)
            cur = [len(values) for key, values in series.items() if split_metric_key(key)[1] in args.metrics]
            if cur:
                lengths.append(max(cur))
        target_len = max(2, min(max(lengths) if lengths else 2, 240))

    chunks = {chunk_id(): build_chunk(case, services, args.metrics, target_len) for case in cases}
    ids = list(chunks.keys())
    rng = random.Random(args.seed)
    rng.shuffle(ids)
    split = max(1, int(len(ids) * args.train_ratio))
    train_ids = set(ids[:split])
    if split >= len(ids):
        train_ids = set(ids[:-1])

    train_chunks = {key: value for key, value in chunks.items() if key in train_ids}
    test_chunks = {key: value for key, value in chunks.items() if key not in train_ids}

    edges = [list(range(len(services))), list(range(len(services)))]
    metadata = {
        "node_num": len(services),
        "metric_num": len(args.metrics),
        "chunk_lenth": int(target_len),
        "chunk_num": len(chunks),
        "edges": edges,
        "edge_source": "self_loop_service_graph",
        "event_num": 1,
        "services": services,
        "metrics": args.metrics,
        "truth_by_scenario": {case.sample_id: list(case.root_services) for case in cases},
    }

    out_dir = Path(args.eadro_root) / "chunks" / args.output_name
    out_dir.mkdir(parents=True, exist_ok=True)
    with (out_dir / "chunk_train.pkl").open("wb") as fw:
        pickle.dump(train_chunks, fw)
    with (out_dir / "chunk_test.pkl").open("wb") as fw:
        pickle.dump(test_chunks, fw)
    (out_dir / "metadata.json").write_text(json.dumps(metadata, ensure_ascii=False, indent=2), encoding="utf-8")

    print(
        json.dumps(
            {
                "dataset": args.output_name,
                "cases": len(cases),
                "train_chunks": len(train_chunks),
                "test_chunks": len(test_chunks),
                "node_num": metadata["node_num"],
                "metric_num": metadata["metric_num"],
                "chunk_lenth": metadata["chunk_lenth"],
                "output_dir": str(out_dir),
            },
            ensure_ascii=False,
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
