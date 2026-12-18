"""Label-free RM-RS telemetry conversion for DiagFusion event embeddings."""
from __future__ import annotations

from collections import defaultdict
import argparse
import json
import math
import os
from pathlib import Path
import re
import sys
import time

for name in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS", "NUMEXPR_NUM_THREADS"):
    os.environ[name] = "1"
BASE = Path(__file__).resolve().parents[1]
ROOT = BASE.parents[3]
SOURCE = BASE / "baselines_src/DiagFusion/DiagFusion-master"
DATA = BASE / "RM-RS/RecShop_M1_v1.0_345_20261001/traditional"
DEFAULT_OUTPUT = ROOT / "outputs/rootmosaic_eval/rm_rs_remaining_repaired/diagfusion_events"


def convert(case):
    import numpy as np
    import pandas as pd
    from mrcbench_common import load_service_metric_series, canonical_service
    from run_rcaeval_metric_mrcbench import series_to_dataframe
    from prepare_nezha_mrcbench import parse_time, LOG_RE
    sys.path.insert(0, str(SOURCE))
    from detector.k_sigma import Ksigma

    started = time.monotonic()
    frame = series_to_dataframe(load_service_metric_series(case)).rename(columns={"time": "timestamp"})
    start, end = int(frame.timestamp.min()), int(frame.timestamp.max()) + 1
    detector = Ksigma()
    events = defaultdict(list)
    services = set()
    counts = {"metric_series": 0, "metric_events": 0, "trace_spans": 0,
              "trace_events": 0, "log_lines": 0, "parsed_logs": 0}
    for column in frame:
        if column == "timestamp":
            continue
        service, metric = column.split("__", 1)
        services.add(service)
        counts["metric_series"] += 1
        if frame[column].nunique() <= 1:
            continue
        detected, ts, score = detector.detection(frame, column, start, end)
        if detected and not math.isnan(score):
            events[service].append([int(ts), f"metric_{service}_{metric}_{'+' if score > 0 else '-'}"])
            counts["metric_events"] += 1

    edge_values = defaultdict(lambda: defaultdict(list))
    topology = set()
    bin_seconds = 5
    for stage in ("pre_fault", "during_fault"):
        path = case.case_dir / f"raw/traces_calltree/{stage}_traces.jsonl"
        if not path.exists():
            path = case.case_dir / f"raw/traces/{stage}_traces.jsonl"
        if not path.exists():
            continue
        spans = {}
        with path.open(encoding="utf-8") as handle:
            for line in handle:
                row = json.loads(line)
                spans[(row.get("trace_id"), row.get("span_id"))] = row
        counts["trace_spans"] += len(spans)
        for row in spans.values():
            callee = canonical_service(row.get("service", ""))
            services.add(callee)
            parent = spans.get((row.get("trace_id"), row.get("parent_span_id")))
            if not parent:
                continue
            caller = canonical_service(parent.get("service", ""))
            if not caller or not callee or caller == callee:
                continue
            topology.add((caller, callee))
            timestamp = parse_time(row["start_time"]).timestamp()
            duration = float(row.get("duration_ms", 0))
            if math.isfinite(duration) and start <= timestamp < end:
                bucket = int((timestamp - start) // bin_seconds)
                edge_values[(caller, callee)][bucket].append(duration)
    times = list(range(start, end, bin_seconds))
    for (caller, callee), buckets in sorted(edge_values.items()):
        values = [float(np.mean(buckets[i])) if buckets[i] else 0.0 for i in range(len(times))]
        data = pd.DataFrame({"timestamp": times, "latency": values})
        detected, ts, score = detector.detection(data, "latency", start, end)
        if detected:
            token = f"trace_{caller}_{callee}"
            events[caller].append([int(ts), token])
            events[callee].append([int(ts), token])
            counts["trace_events"] += 1

    logs = []
    for stage in ("pre_fault", "during_fault"):
        for path in sorted((case.case_dir / "raw/logs").glob(stage + "__*.log")):
            service = canonical_service(path.stem.split("__", 1)[1])
            services.add(service)
            with path.open(encoding="utf-8", errors="replace") as handle:
                for line in handle:
                    counts["log_lines"] += 1
                    match = LOG_RE.match(line.strip())
                    try:
                        if match:
                            timestamp = parse_time(match.group("time").replace(" ", "T") + "." + match.group("ms") + "Z").timestamp()
                            message = match.group("msg")
                        else:
                            stamp, message = line.strip().split(" ", 1)
                            timestamp = parse_time(stamp).timestamp()
                            embedded = re.match(r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2},\d{3})\s+(.*)", message)
                            if embedded:
                                timestamp = parse_time(embedded.group(1).replace(" ", "T").replace(",", ".") + "Z").timestamp()
                                message = embedded.group(2)
                    except (ValueError, KeyError):
                        continue
                    if start <= timestamp < end:
                        logs.append([timestamp, service, stage, message])
                        counts["parsed_logs"] += 1
    return {"schema": "rmrs-diagfusion-events-v2", "sample_id": case.sample_id,
            "services": sorted(services - {""}), "events": dict(events), "logs": logs,
            "topology": sorted(topology), "counts": counts, "elapsed_sec": time.monotonic() - started,
            "window_start": start, "window_end": end,
            "trace_bin_seconds": bin_seconds, "detector": "upstream Ksigma defaults: k=3, window=60, std_floor=0.1*mean",
            "labels_used_for_features": False}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--max-cases", type=int)
    args = parser.parse_args()
    from mrcbench_common import discover_cases
    cases = discover_cases(DATA, min_roots=1, max_cases=args.max_cases)
    args.output.mkdir(parents=True, exist_ok=True)
    for index, case in enumerate(cases, 1):
        path = args.output / (case.sample_id + ".json")
        if path.exists() and json.loads(path.read_text()).get("schema") == "rmrs-diagfusion-events-v2":
            print(f"CACHED {index}/{len(cases)} {case.sample_id}", flush=True)
            continue
        result = convert(case)
        path.write_text(json.dumps(result), encoding="utf-8")
        print(f"EVENTS {index}/{len(cases)} seconds={result['elapsed_sec']:.1f} counts={result['counts']}", flush=True)


if __name__ == "__main__":
    main()
