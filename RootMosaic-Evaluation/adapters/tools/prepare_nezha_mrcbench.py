from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import re
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
from mrcbench_common import canonical_service, discover_cases, filter_cases_by_sample_ids, load_sample_ids


def parse_time(value: str) -> datetime:
    return datetime.fromisoformat(str(value).replace("Z", "+00:00")).astimezone(timezone.utc)


def minute_text(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%d %H:%M")


def date_text(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%d")


def hm_text(dt: datetime) -> str:
    return dt.strftime("%H_%M")


def ns(dt: datetime) -> int:
    return int(dt.timestamp() * 1_000_000_000)


def pod_name(service: str) -> str:
    svc = canonical_service(service)
    return f"ts-{svc}-service-00000"


def service_from_pod(pod: str) -> str:
    text = str(pod)
    if text.startswith("ts-") and text.endswith("-service-00000"):
        return text[3:-14]
    return canonical_service(text)


def safe_id(sample_id: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9_.-]+", "_", sample_id)
    digest = hashlib.sha1(sample_id.encode("utf-8")).hexdigest()[:10]
    return f"{cleaned[:48]}_{digest}"


def read_jsonl(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    rows: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as fr:
        for line in fr:
            if line.strip():
                rows.append(json.loads(line))
    return rows


def pick_stage_minute(case_dir: Path, stage: str) -> datetime:
    trace_path = case_dir / "raw" / "traces_calltree" / f"{stage}_traces.jsonl"
    rows = read_jsonl(trace_path)
    if not rows:
        trace_path = case_dir / "raw" / "traces" / f"{stage}_traces.jsonl"
        rows = read_jsonl(trace_path)
    times = [parse_time(row["start_time"]) for row in rows if row.get("start_time")]
    if times:
        first = min(times)
        return first.replace(second=0, microsecond=0)

    manifest = case_dir / "raw" / "metrics" / "manifest.json"
    data = json.loads(manifest.read_text(encoding="utf-8"))
    window = data.get("stage_windows", {}).get(stage, {})
    return parse_time(window["window_start_at"]).replace(second=0, microsecond=0)


def write_trace(case_dir: Path, stage: str, out_dir: Path, target_minute: datetime, max_spans: int) -> tuple[set[str], dict[str, list[tuple[datetime, datetime, str]]]]:
    trace_path = case_dir / "raw" / "traces_calltree" / f"{stage}_traces.jsonl"
    rows = read_jsonl(trace_path)
    if not rows:
        trace_path = case_dir / "raw" / "traces" / f"{stage}_traces.jsonl"
        rows = read_jsonl(trace_path)

    date = date_text(target_minute)
    hm = hm_text(target_minute)
    trace_dir = out_dir / date / "trace"
    traceid_dir = out_dir / date / "traceid"
    trace_dir.mkdir(parents=True, exist_ok=True)
    traceid_dir.mkdir(parents=True, exist_ok=True)
    trace_file = trace_dir / f"{hm}_trace.csv"
    traceid_file = traceid_dir / f"{hm}_traceid.csv"

    traceids: set[str] = set()
    spans_by_pod: dict[str, list[tuple[datetime, datetime, str]]] = defaultdict(list)
    selected: list[dict[str, Any]] = []
    for row in rows:
        start_raw = row.get("start_time")
        if not start_raw:
            continue
        start = parse_time(start_raw)
        if start.strftime("%Y-%m-%d %H:%M") != minute_text(target_minute):
            continue
        selected.append(row)

    if not selected and rows:
        selected = rows[: min(max_spans, len(rows))]
    elif max_spans > 0 and len(selected) > max_spans:
        selected = selected[:max_spans]

    if os.environ.get("NEZHA_RMRS_REPAIR") == "1":
        selected = list({(row.get("trace_id"), row.get("span_id")): row for row in selected}.values())

    span_ids = {str(row.get("span_id")) for row in selected if row.get("span_id")}
    with trace_file.open("w", newline="", encoding="utf-8") as fw:
        writer = csv.DictWriter(
            fw,
            fieldnames=[
                "TraceID",
                "SpanID",
                "ParentID",
                "PodName",
                "OperationName",
                "StartTimeUnixNano",
                "EndTimeUnixNano",
                "Duration",
            ],
        )
        writer.writeheader()
        for row in selected:
            trace_id = str(row.get("trace_id") or "")
            span_id = str(row.get("span_id") or "")
            if not trace_id or not span_id:
                continue
            parent = str(row.get("parent_span_id") or "root")
            if parent not in span_ids:
                parent = "root"
            service = canonical_service(str(row.get("service") or row.get("collector_query_service") or "unknown"))
            pod = pod_name(service)
            start = parse_time(row["start_time"])
            end = parse_time(row.get("end_time") or row["start_time"])
            traceids.add(trace_id)
            spans_by_pod[pod].append((start, end, span_id))
            writer.writerow(
                {
                    "TraceID": trace_id,
                    "SpanID": span_id,
                    "ParentID": parent,
                    "PodName": pod,
                    "OperationName": str(row.get("operation") or "operation"),
                    "StartTimeUnixNano": ns(start),
                    "EndTimeUnixNano": ns(end),
                    "Duration": int(max(0, (end.timestamp() - start.timestamp()) * 1_000_000)),
                }
            )

    with traceid_file.open("w", encoding="utf-8") as fw:
        for trace_id in sorted(traceids):
            fw.write(f"{trace_id}\n")
    return traceids, spans_by_pod


LOG_RE = re.compile(r"^\[pod/(?P<pod>[^/]+)/(?P<container>[^\]]+)\]\s+(?P<time>\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2}),(?P<ms>\d{3})\s+(?P<msg>.*)$")


def write_logs(case_dir: Path, stage: str, out_dir: Path, target_minute: datetime, spans_by_pod: dict[str, list[tuple[datetime, datetime, str]]], max_logs: int) -> None:
    date = date_text(target_minute)
    hm = hm_text(target_minute)
    log_dir = out_dir / date / "log"
    log_dir.mkdir(parents=True, exist_ok=True)
    log_file = log_dir / f"{hm}_log.csv"
    minute = minute_text(target_minute)
    rows: list[dict[str, Any]] = []

    for path in sorted((case_dir / "raw" / "logs").glob(f"{stage}__*.log")):
        service = canonical_service(path.stem.split("__", 1)[-1])
        pod = pod_name(service)
        spans = spans_by_pod.get(pod)
        if not spans:
            continue
        with path.open("r", encoding="utf-8", errors="ignore") as fr:
            for line in fr:
                match = LOG_RE.match(line.strip())
                if match:
                    dt = datetime.strptime(f"{match.group('time')}.{match.group('ms')}", "%Y-%m-%d %H:%M:%S.%f").replace(tzinfo=timezone.utc)
                    message = match.group("msg")
                else:
                    parts = line.strip().split(" ", 1)
                    if len(parts) != 2:
                        continue
                    try:
                        dt = parse_time(parts[0])
                    except ValueError:
                        continue
                    message = parts[1]
                    if os.environ.get("NEZHA_RMRS_REPAIR") == "1":
                        embedded = re.match(r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2},\d{3})\s+(.*)", message)
                        if embedded:
                            dt = datetime.strptime(embedded.group(1), "%Y-%m-%d %H:%M:%S,%f").replace(tzinfo=timezone.utc)
                            message = embedded.group(2)
                if minute_text(dt) != minute:
                    continue
                span_id = min(
                    spans,
                    key=lambda item: 0 if item[0] <= dt <= item[1] else min(abs((dt - item[0]).total_seconds()), abs((dt - item[1]).total_seconds())),
                )[2]
                rows.append(
                    {
                        "Timestamp": dt.isoformat().replace("+00:00", "Z"),
                        "TimeUnixNano": ns(dt),
                        "Node": "mrcbench",
                        "PodName": pod,
                        "Container": service,
                        "TraceID": "",
                        "SpanID": span_id,
                        "Log": json.dumps({"log": message}, ensure_ascii=False),
                    }
                )
                if max_logs > 0 and len(rows) >= max_logs:
                    break
        if max_logs > 0 and len(rows) >= max_logs:
            break

    with log_file.open("w", newline="", encoding="utf-8") as fw:
        writer = csv.DictWriter(fw, fieldnames=["Timestamp", "TimeUnixNano", "Node", "PodName", "Container", "TraceID", "SpanID", "Log"])
        writer.writeheader()
        writer.writerows(rows)


def write_metrics(case_dir: Path, stage: str, out_dir: Path, target_minute: datetime) -> None:
    date = date_text(target_minute)
    metric_dir = out_dir / date / "metric"
    metric_dir.mkdir(parents=True, exist_ok=True)
    minute = minute_text(target_minute)
    buckets: dict[str, dict[str, list[float]]] = defaultdict(lambda: defaultdict(list))

    path = case_dir / "raw" / "metrics" / "metrics_v2.jsonl"
    with path.open("r", encoding="utf-8") as fr:
        for line in fr:
            if not line.strip():
                continue
            row = json.loads(line)
            if row.get("stage") != stage:
                continue
            timestamp = parse_time(row["timestamp"])
            if minute_text(timestamp) != minute:
                continue
            service = canonical_service(row.get("service") or "")
            metric = str(row.get("metric") or "")
            value = row.get("value")
            if not service or value is None:
                continue
            if metric == "container_cpu_usage_cores":
                buckets[service]["cpu"].append(float(value) * 100.0)
            elif metric in {"container_memory_working_set_bytes", "container_memory_usage_bytes"}:
                buckets[service]["memory"].append(float(value) / 1_000_000.0)

    services = sorted(set(buckets) | {"catalog", "catalog-gw", "pricing", "checkout", "inventory", "search", "cart", "order", "user", "backend", "sasrec", "review-query"})
    for service in services:
        pod = pod_name(service)
        cpu = max(buckets[service]["cpu"]) if buckets[service]["cpu"] else 0.0
        memory = max(buckets[service]["memory"]) if buckets[service]["memory"] else 0.0
        out_file = metric_dir / f"{pod}_metric.csv"
        with out_file.open("w", newline="", encoding="utf-8") as fw:
            writer = csv.DictWriter(fw, fieldnames=["Time", "TimeStamp", "PodName", "CpuUsageRate(%)", "MemoryUsageRate(%)"])
            writer.writeheader()
            writer.writerow(
                {
                    "Time": f"{minute}:00 +0000 UTC",
                    "TimeStamp": int(target_minute.timestamp()),
                    "PodName": pod,
                    "CpuUsageRate(%)": cpu,
                    "MemoryUsageRate(%)": memory,
                }
            )


def write_fault_list(case, out_dir: Path, abnormal_time: datetime) -> None:
    date = date_text(abnormal_time)
    fault_file = out_dir / date / f"{date}-fault_list.json"
    fault_file.parent.mkdir(parents=True, exist_ok=True)
    hour = abnormal_time.strftime("%H")
    faults = []
    for idx, service in enumerate(case.root_services):
        faults.append(
            {
                "inject_time": abnormal_time.strftime("%Y-%m-%d %H:%M"),
                "inject_pod": pod_name(service),
                "inject_type": case.fault_types[idx] if idx < len(case.fault_types) else "mrcbench_fault",
            }
        )
    fault_file.write_text(json.dumps({hour: faults}, indent=2), encoding="utf-8")


def prepare_case(case, out_root: Path, max_trace_spans: int, max_logs: int) -> dict[str, Any]:
    case_root = out_root / "cases" / safe_id(case.sample_id)
    construct_dir = case_root / "construct_data"
    rca_dir = case_root / "rca_data"
    normal_time = pick_stage_minute(case.case_dir, "pre_fault")
    abnormal_time = pick_stage_minute(case.case_dir, "during_fault")

    _, normal_span_by_pod = write_trace(case.case_dir, "pre_fault", construct_dir, normal_time, max_trace_spans)
    _, abnormal_span_by_pod = write_trace(case.case_dir, "during_fault", rca_dir, abnormal_time, max_trace_spans)
    write_logs(case.case_dir, "pre_fault", construct_dir, normal_time, normal_span_by_pod, max_logs)
    write_logs(case.case_dir, "during_fault", rca_dir, abnormal_time, abnormal_span_by_pod, max_logs)
    write_metrics(case.case_dir, "pre_fault", construct_dir, normal_time)
    write_metrics(case.case_dir, "during_fault", rca_dir, abnormal_time)
    write_fault_list(case, rca_dir, abnormal_time)

    return {
        "sample_id": case.sample_id,
        "case_dir": str(case.case_dir),
        "prepared_dir": str(case_root),
        "construct_data": str(construct_dir),
        "rca_data": str(rca_dir),
        "normal_time": minute_text(normal_time),
        "abnormal_time": minute_text(abnormal_time),
        "truth_services": list(case.root_services),
        "root_count": case.root_count,
        "answer_type": case.answer_type,
        "fault_category": case.category,
        "composition_type": case.composition,
        "interaction_pattern": case.interaction,
        "path_relation": case.path_relation,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Prepare MRCBench RecShop cases for the original Nezha event-graph pipeline.")
    parser.add_argument("--mrcbench-root", default="MRCBench/RecShop数据集")
    parser.add_argument("--output-dir", required=True)
    parser.add_argument("--include-sample-ids", default=None)
    parser.add_argument("--min-roots", type=int, default=1)
    parser.add_argument("--max-cases", type=int, default=None)
    parser.add_argument("--max-trace-spans", type=int, default=300)
    parser.add_argument("--max-logs", type=int, default=600)
    args = parser.parse_args()

    cases = discover_cases(Path(args.mrcbench_root), min_roots=args.min_roots, max_cases=args.max_cases)
    sample_ids = load_sample_ids(Path(args.include_sample_ids)) if args.include_sample_ids else None
    cases = filter_cases_by_sample_ids(cases, sample_ids)
    out_root = Path(args.output_dir)
    out_root.mkdir(parents=True, exist_ok=True)

    prepared = [prepare_case(case, out_root, args.max_trace_spans, args.max_logs) for case in cases]
    (out_root / "metadata.json").write_text(json.dumps({"cases": prepared}, indent=2), encoding="utf-8")
    print(f"prepared={len(prepared)} output={out_root}")


if __name__ == "__main__":
    main()
