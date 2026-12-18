"""Run original Nezha pattern ranking serially with RM-RS telemetry repairs."""
from __future__ import annotations

import argparse
from collections import defaultdict
import json
import logging
import os
from pathlib import Path
import subprocess
import sys
import time
import traceback

for name in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS", "NUMEXPR_NUM_THREADS"):
    os.environ[name] = "1"
os.environ["NEZHA_SERIAL"] = "1"
os.environ["NEZHA_RMRS_REPAIR"] = "1"
os.environ["NEZHA_QUIET"] = "1"
os.environ["PYTHONWARNINGS"] = "ignore"
BASE = Path(__file__).resolve().parents[1]
ROOT = BASE.parents[3]
OUT = ROOT / "outputs/rootmosaic_eval/rm_rs_remaining_repaired"
DATA = BASE / "RM-RS/RecShop_M1_v1.0_345_20261001/traditional"
FOLDS = ROOT / "outputs/rootmosaic_eval/rm_rs_20261001"


def event_depth(self, event_id):
    if not hasattr(self, "_rmrs_depths"):
        parents = defaultdict(list)
        nodes = set(self.adjacency_list)
        for source, targets in self.adjacency_list.items():
            for target in targets:
                parents[target].append(source)
                nodes.add(target)
        from log_parsing import from_id_to_template
        memo = {}

        def depth(node, active):
            if node in memo:
                return memo[node]
            if node in active:
                raise ValueError("Cycle in Nezha event-instance graph")
            text = from_id_to_template(node.event, self.log_template_miner)
            increment = int("start" in text and "TraceID" not in text)
            value = increment + max([depth(parent, active | {node}) for parent in parents[node]] or [0])
            memo[node] = value
            return value

        self._rmrs_depths = {}
        for node in nodes:
            candidate = (depth(node, set()), node.pod)
            if candidate > self._rmrs_depths.get(node.event, (-1, "")):
                self._rmrs_depths[node.event] = candidate
    return self._rmrs_depths.get(event_id, (0, ""))


def child(case_dir, output, prepared_root):
    logging.disable(logging.CRITICAL)
    import numpy as np
    from mrcbench_common import discover_cases, canonical_service
    from prepare_nezha_mrcbench import prepare_case
    case = discover_cases(Path(case_dir), min_roots=1)[0]
    started = time.monotonic()
    result = {"sample_id": case.sample_id, "truth_services": list(case.root_services),
              "ranking": [], "error": ""}
    try:
        meta = prepare_case(case, Path(prepared_root), max_trace_spans=0, max_logs=0)
        import pandas as pd
        rejected_log_links = 0
        for key in ("construct_data", "rca_data"):
            directory = Path(meta[key])
            trace_file = next(directory.glob("*/trace/*_trace.csv"))
            log_file = next(directory.glob("*/log/*_log.csv"))
            traces = pd.read_csv(trace_file, dtype={"SpanID": str})
            logs = pd.read_csv(log_file, dtype={"SpanID": str})
            span_times = {row.SpanID: (row.StartTimeUnixNano, row.EndTimeUnixNano)
                          for row in traces.itertuples()}
            valid = [row.SpanID in span_times and
                     span_times[row.SpanID][0] <= row.TimeUnixNano <= span_times[row.SpanID][1]
                     for row in logs.itertuples()]
            rejected_log_links += len(valid) - sum(valid)
            logs.loc[valid].to_csv(log_file, index=False)
        print("PREPARED", flush=True)
        baseline = defaultdict(list)
        with (case.case_dir / "raw/metrics/metrics_v2.jsonl").open(encoding="utf-8") as handle:
            for line in handle:
                row = json.loads(line)
                if row.get("stage") != "pre_fault" or row.get("value") is None:
                    continue
                metric = row.get("metric")
                if metric == "container_cpu_usage_cores":
                    field, value = "CpuUsageRate(%)", float(row["value"]) * 100
                elif metric in ("container_memory_working_set_bytes", "container_memory_usage_bytes"):
                    field, value = "MemoryUsageRate(%)", float(row["value"]) / 1e6
                else:
                    continue
                if np.isfinite(value):
                    baseline[(canonical_service(row.get("service", "")), field)].append(value)
        thresholds = {key: float(np.mean(values) + 6 * np.std(values))
                      for key, values in baseline.items()}
        sys.path.insert(0, str(BASE / "baselines_src/Nezha"))
        import alarm
        import data_integrate
        from pattern_ranker import get_pattern, pattern_ranker
        from drain3 import TemplateMiner
        from drain3.template_miner_config import TemplateMinerConfig
        from run_nezha_mrcbench import service_from_nezha_pod

        def calibrated_alarm(pod, metric_type, metric_value, std_num, ns):
            if metric_type == "NetworkP90(ms)":
                return metric_value > 300
            key = (service_from_nezha_pod(pod), metric_type)
            return key in thresholds and metric_value > thresholds[key]

        # The converted resource values are cores*100 and MB, not utilization
        # percentages. Compare them with pre-fault thresholds in the same units.
        alarm.determine_alarm = calibrated_alarm
        data_integrate.EventGraph.get_deepth_pod = event_depth
        config = TemplateMinerConfig()
        config.load(str(BASE / "baselines_src/Nezha/log_template/drain3_ts.ini"))
        config.profiling_enabled = False
        miner = TemplateMiner(config=config)
        normal, graphs, normal_alarm = get_pattern(meta["normal_time"], "ts", meta["construct_data"], miner)
        print(f"NORMAL graphs={len(graphs)} patterns={len(normal)}", flush=True)
        abnormal_details = {}

        def capture_abnormal(*values, **options):
            patterns, event_graphs, alarms = get_pattern(*values, **options)
            abnormal_details.update(patterns=patterns, graphs=len(event_graphs), alarms=alarms)
            return patterns, event_graphs, alarms

        pattern_ranker.__globals__["get_pattern"] = capture_abnormal
        ranked, abnormal_patterns = pattern_ranker(normal, graphs, meta["abnormal_time"], "ts", miner,
                                                    rca_path=meta["rca_data"])
        seen = set()
        for item in ranked:
            service = service_from_nezha_pod(item.get("pod", ""))
            if service == "frontend":
                raise ValueError("Original Nezha returned an unmapped default frontend pod")
            if service and service not in seen:
                seen.add(service)
                result["ranking"].append({"candidate": service, "score": float(item.get("score", 0)),
                                          "pod": item["pod"]})
        result.update({"raw_result": ranked, "normal_graphs": len(graphs),
                       "normal_patterns": len(normal), "abnormal_patterns": len(abnormal_patterns),
                       "template_count": len(miner.drain.clusters), "normal_alarm_count": len(normal_alarm),
                       "status": "ok" if ranked else "no_pattern_detected",
                       "resource_alarm_rule": "pre_fault_mean_plus_6std_in_native_units",
                       "normal_pattern_counts": normal, "abnormal_details": abnormal_details,
                       "templates": {str(cluster.cluster_id): cluster.get_template() for cluster in miner.drain.clusters},
                       "rejected_out_of_span_log_links": rejected_log_links,
                       "prepared": meta})
        if not graphs or not normal:
            raise ValueError("No normal event graph/pattern; input cannot support Nezha")
    except Exception as exc:
        result["ranking"] = []
        result["error"] = f"{type(exc).__name__}: {exc}"
        result["traceback"] = traceback.format_exc()
    result["elapsed_sec"] = time.monotonic() - started
    def numpy_scalar(value):
        if isinstance(value, np.generic):
            return value.item()
        raise TypeError(f"Unsupported result value: {type(value).__name__}")

    Path(output).write_text(json.dumps(result, indent=2, default=numpy_scalar), encoding="utf-8")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--child")
    parser.add_argument("--result")
    parser.add_argument("--output", type=Path, default=OUT)
    parser.add_argument("--probe", action="store_true")
    parser.add_argument("--timeout", type=int, default=180)
    parser.add_argument("--retry-errors", action="store_true")
    args = parser.parse_args()
    if args.child:
        child(args.child, args.result, args.output / "nezha_prepared")
        return
    import psutil
    from mrcbench_common import discover_cases, score_ranking, summarize, summarize_by_group, write_csv, write_json
    cases = discover_cases(DATA, min_roots=1)
    fold_by_id = {}
    for fold in range(4):
        for sid in json.loads((FOLDS / f"F{fold}/test_sample_ids.json").read_text()):
            fold_by_id[sid] = fold
    cases.sort(key=lambda c: (fold_by_id[c.sample_id], c.sample_id))
    if args.probe:
        cases = [next(c for c in cases if c.root_count == n) for n in (1, 2, 3)]
    cache = args.output / "nezha_cases"
    cache.mkdir(parents=True, exist_ok=True)
    write_json(args.output / "nezha_protocol.json", {
        "source": "original Nezha event integration, pattern support and ranking",
        "threads": 1, "case_parallelism": 1, "worker_pool": False,
        "template_scope": "fresh miner per case, shared normal and abnormal windows, no persisted demo templates",
        "resource_alarms": "pre-fault mean plus 6 population standard deviations in same native units",
        "network_alarm_ms": 300, "window": "first trace minute in each stage",
        "trace_span_cap": None, "log_cap": None, "event_timestamps": "int64 nanoseconds",
        "log_linkage": "same-service temporal containment; nearest links outside spans rejected",
        "depth": "event-instance DAG, rather than cycling through template IDs",
        "structural_templates": "SpanStart/SpanEnd prefixes preserve distinct event types in Drain",
        "timeout_sec": args.timeout,
    })
    by_fold = {i: [] for i in range(4)}
    for index, case in enumerate(cases, 1):
        path = cache / (case.sample_id + ".json")
        retry = args.retry_errors and path.exists() and json.loads(path.read_text()).get("error")
        print(f"START {index}/{len(cases)} {case.sample_id}", flush=True)
        if not path.exists() or retry:
            if retry:
                path.unlink()
            cmd = [sys.executable, str(Path(__file__).resolve()), "--child", str(case.case_dir),
                   "--result", str(path), "--output", str(args.output)]
            with path.with_suffix(".log").open("w", encoding="utf-8") as log:
                proc = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT)
                psutil.Process(proc.pid).nice(psutil.BELOW_NORMAL_PRIORITY_CLASS)
                try:
                    proc.wait(timeout=args.timeout)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
                    write_json(path, {"ranking": [], "error": f"TimeoutError: {args.timeout}s",
                                      "elapsed_sec": args.timeout})
                if not path.exists():
                    write_json(path, {"ranking": [], "error": f"ChildProcessError: {proc.returncode}",
                                      "elapsed_sec": 0})
        pred = json.loads(path.read_text(encoding="utf-8"))
        ranking = [x["candidate"] for x in pred["ranking"]]
        fold = fold_by_id[case.sample_id]
        row = {"method": "nezha", "sample_id": case.sample_id, "root_count": case.root_count,
               "truth_services": "|".join(case.root_services), "pred_services": "|".join(ranking[:5]),
               "answer_type": case.answer_type, "fault_category": case.category,
               "composition_type": case.composition, "interaction_pattern": case.interaction,
               "path_relation": case.path_relation, "elapsed_sec": pred["elapsed_sec"],
               "error": pred["error"], **score_ranking(ranking, case.root_services, [1, 3, 5])}
        by_fold[fold].append(row)
        directory = args.output / f"fold_runs/F{fold}/nezha"
        write_csv(directory / "per_case.csv", by_fold[fold])
        write_json(directory / "summary.json", {"method": "nezha", "summary": summarize(by_fold[fold], [1, 3, 5]),
                   "summary_by_root_count": summarize_by_group(by_fold[fold], "root_count", [1, 3, 5])})
        print(f"DONE {index}/{len(cases)} seconds={pred['elapsed_sec']:.1f} top={row['pred_services']} error={row['error']}", flush=True)


if __name__ == "__main__":
    main()
