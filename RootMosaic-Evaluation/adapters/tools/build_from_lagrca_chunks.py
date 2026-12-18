"""Build a CauseLens graph dataset from LagRCA/Eadro-style chunks.

This is a lightweight data-entry adapter used for baseline experiments.  It
does not modify CauseLens model code; it only writes the file layout consumed by
``causelens/RCA/dataset.py``:

  <out>/graph_nodes.csv
  <out>/graph_edges.csv
  <out>/feats/<date>/{api,pod,edge}/*.csv
  <out>/../groundtruth_csv/groundtruth-k8s-1-<date>.csv

The adapter maps each service to one api node and one pod node.  Node features
are the chunk metric channels.  Trace topology edges become api2api edges, and
each service pod is linked to its corresponding api node through pod2api.
"""

from __future__ import annotations

import argparse
import json
import math
import pickle
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, Iterable, List, Tuple

import numpy as np
import pandas as pd


def _safe_time(ts: datetime) -> str:
    return ts.strftime("%Y-%m-%d %H:%M:%S").replace(":", "-")


def _load_chunks(chunk_dir: Path) -> Tuple[dict, Dict, Dict]:
    metadata = json.loads((chunk_dir / "metadata.json").read_text(encoding="utf-8"))
    with (chunk_dir / "chunk_train.pkl").open("rb") as f:
        train_chunks = pickle.load(f)
    with (chunk_dir / "chunk_test.pkl").open("rb") as f:
        test_chunks = pickle.load(f)
    return metadata, train_chunks, test_chunks


def _write_graph_files(out_graph: Path, services: List[str], edges: List[List[int]]) -> None:
    rows = []
    for idx, service in enumerate(services):
        rows.append({"node_id": idx, "node_type": "api", "node_name": service})
    for idx, service in enumerate(services):
        rows.append({"node_id": idx, "node_type": "pod", "node_name": service})
    pd.DataFrame(rows).to_csv(out_graph / "graph_nodes.csv", index=False)

    edge_rows = []
    if edges and len(edges) == 2:
        for src, dst in zip(edges[0], edges[1]):
            src_i, dst_i = int(src), int(dst)
            if 0 <= src_i < len(services) and 0 <= dst_i < len(services):
                edge_rows.append({"src": src_i, "dst": dst_i, "edge_type": "api2api"})
    for idx in range(len(services)):
        edge_rows.append({"src": idx, "dst": idx, "edge_type": "pod2api"})
    pd.DataFrame(edge_rows).drop_duplicates().to_csv(out_graph / "graph_edges.csv", index=False)


def _write_minute_features(
    out_graph: Path,
    date: str,
    minute_idx: int,
    metrics_arr: np.ndarray,
    metrics: List[str],
    edge_pairs: List[Tuple[int, int, str]],
) -> None:
    """Write one minute of api/pod/edge features.

    ``metrics_arr`` is [node, metric].
    """
    cur = datetime.strptime(date, "%Y-%m-%d") + timedelta(minutes=minute_idx)
    stamp = _safe_time(cur)

    api_dir = out_graph / "feats" / date / "api"
    pod_dir = out_graph / "feats" / date / "pod"
    edge_dir = out_graph / "feats" / date / "edge"
    api_dir.mkdir(parents=True, exist_ok=True)
    pod_dir.mkdir(parents=True, exist_ok=True)
    edge_dir.mkdir(parents=True, exist_ok=True)

    arr = np.asarray(metrics_arr, dtype=np.float32)
    df = pd.DataFrame(arr, columns=metrics)
    df.to_csv(api_dir / f"api_feats_{stamp}.csv", index=False)
    df.to_csv(pod_dir / f"pod_feats_{stamp}.csv", index=False)

    # CauseLens only consumes the ``count`` column for edge features.
    edge_df = pd.DataFrame(
        [{"src": s, "dst": d, "etype": etype, "count": 1.0} for s, d, etype in edge_pairs]
    )
    edge_df.to_csv(edge_dir / f"edge_feats_{stamp}.csv", index=False)


def _iter_chunk_minutes(chunks: Dict) -> Iterable[np.ndarray]:
    for _, chunk in chunks.items():
        arr = np.asarray(chunk["metrics"], dtype=np.float32)  # [N, T, M]
        for t in range(arr.shape[1]):
            yield arr[:, t, :]


def _label_for_chunk(chunk: Dict, services: List[str]) -> Tuple[str, str]:
    service = str(chunk.get("service") or services[int(chunk.get("culprit", 0))])
    failure_type = str(chunk.get("failure_type") or "fault").replace(" ", "_")
    return service, failure_type


def build_dataset(
    chunk_dir: Path,
    out_root: Path,
    dataset_name: str,
    train_start: str,
    test_date: str,
    train_days: int,
    test_gap_minutes: int,
    max_train_minutes: int | None,
    fill_train_missing: bool,
) -> dict:
    metadata, train_chunks, test_chunks = _load_chunks(chunk_dir)
    services = [str(x) for x in metadata["services"]]
    metrics = [str(x) for x in metadata["metrics"]]
    out_graph = out_root / dataset_name / "graph"
    out_graph.mkdir(parents=True, exist_ok=True)

    _write_graph_files(out_graph, services, metadata.get("edges", []))
    graph_edges = pd.read_csv(out_graph / "graph_edges.csv")
    edge_pairs = [(int(r.src), int(r.dst), str(r.edge_type)) for r in graph_edges.itertuples(index=False)]

    # Training: fill up to ``train_days`` full days using normal chunks.
    train_dates = [
        (datetime.strptime(train_start, "%Y-%m-%d") + timedelta(days=i)).strftime("%Y-%m-%d")
        for i in range(train_days)
    ]
    train_capacity_minutes = train_days * 24 * 60
    if max_train_minutes is None:
        max_train_minutes = train_capacity_minutes
    max_train_minutes = min(max_train_minutes, train_capacity_minutes)
    zero = np.zeros((len(services), len(metrics)), dtype=np.float32)
    for global_minute, arr in enumerate(_iter_chunk_minutes(train_chunks)):
        if global_minute >= max_train_minutes:
            break
        date = train_dates[global_minute // 1440]
        minute = global_minute % 1440
        _write_minute_features(out_graph, date, minute, arr, metrics, edge_pairs)
    # Optionally fill any remaining minutes so CauseLens does not silently
    # substitute zeros.  For fast adapted baselines we intentionally leave the
    # unwritten minutes to CauseLens' built-in zero fallback.
    written = min(max_train_minutes, sum(np.asarray(c["metrics"]).shape[1] for c in train_chunks.values()))
    if fill_train_missing:
        for global_minute in range(written, train_capacity_minutes):
            date = train_dates[global_minute // 1440]
            minute = global_minute % 1440
            _write_minute_features(out_graph, date, minute, zero, metrics, edge_pairs)

    # Testing: place each case at a separated minute in one synthetic day.
    gt_rows = []
    test_date_dt = datetime.strptime(test_date, "%Y-%m-%d")
    for case_idx, (_, chunk) in enumerate(test_chunks.items()):
        minute = case_idx * test_gap_minutes
        if minute >= 24 * 60:
            raise ValueError("test_gap_minutes is too large for the number of cases")
        arr = np.asarray(chunk["metrics"], dtype=np.float32)
        # Write the first two minutes.  With failure_duration=1, CauseLens uses
        # the first graph and may read the next edge feature during aggregation.
        _write_minute_features(out_graph, test_date, minute, arr[:, 0, :], metrics, edge_pairs)
        next_arr = arr[:, 1, :] if arr.shape[1] > 1 else arr[:, 0, :]
        if minute + 1 < 24 * 60:
            _write_minute_features(out_graph, test_date, minute + 1, next_arr, metrics, edge_pairs)
        service, failure_type = _label_for_chunk(chunk, services)
        gt_rows.append(
            {
                "timestamp": int((test_date_dt + timedelta(minutes=minute)).timestamp()),
                "level": "service",
                "cmdb_id": service,
                "failure_type": failure_type,
            }
        )

    gt_dir = out_graph.parent / "groundtruth_csv"
    gt_dir.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(gt_rows).to_csv(gt_dir / f"groundtruth-k8s-1-{test_date}.csv", index=False)

    summary = {
        "dataset_name": dataset_name,
        "source_chunk_dir": str(chunk_dir),
        "out_graph": str(out_graph),
        "services": services,
        "metrics": metrics,
        "train_dates": train_dates,
        "test_dates": [test_date],
        "train_chunks": len(train_chunks),
        "max_train_minutes": max_train_minutes,
        "fill_train_missing": fill_train_missing,
        "test_chunks": len(test_chunks),
        "failure_types": sorted({r["failure_type"] for r in gt_rows}),
        "failure_duration": 1,
        "adapter": str(Path(__file__).name),
    }
    (out_graph.parent / "adapter_summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    return summary


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--chunk-dir", required=True)
    parser.add_argument("--out-root", required=True)
    parser.add_argument("--dataset-name", required=True)
    parser.add_argument("--train-start", default="2026-01-01")
    parser.add_argument("--test-date", default="2026-01-10")
    parser.add_argument("--train-days", type=int, default=3)
    parser.add_argument("--test-gap-minutes", type=int, default=10)
    parser.add_argument("--max-train-minutes", type=int, default=None)
    parser.add_argument("--fill-train-missing", action="store_true")
    args = parser.parse_args()
    summary = build_dataset(
        chunk_dir=Path(args.chunk_dir),
        out_root=Path(args.out_root),
        dataset_name=args.dataset_name,
        train_start=args.train_start,
        test_date=args.test_date,
        train_days=args.train_days,
        test_gap_minutes=args.test_gap_minutes,
        max_train_minutes=args.max_train_minutes,
        fill_train_missing=args.fill_train_missing,
    )
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
