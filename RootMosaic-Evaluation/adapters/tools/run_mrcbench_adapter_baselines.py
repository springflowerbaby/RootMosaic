from __future__ import annotations

import argparse
import json
import math
import sys
import time
import warnings
from collections import defaultdict
from pathlib import Path
from typing import Any, Iterable

import numpy as np

warnings.filterwarnings("ignore", category=FutureWarning, module="statsmodels")

from mrcbench_common import (
    REC_SHOP_EDGES,
    MRCBenchCase,
    canonical_service,
    case_inject_time,
    discover_cases,
    filter_cases_by_sample_ids,
    load_sample_ids,
    load_service_metric_series,
    score_ranking,
    summarize,
    summarize_by_group,
    unique_ranked_services,
    write_csv,
    write_json,
)


def parse_k_values(text: str) -> list[int]:
    return [int(part.strip()) for part in text.split(",") if part.strip()]


def load_json(path: Path | None) -> dict[str, Any]:
    if not path:
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def train_ids_from_metadata(path: Path | None, cases: list[MRCBenchCase]) -> set[str] | None:
    if not path:
        return None
    data = load_json(path)
    values = data.get("train_sample_ids")
    if isinstance(values, list) and values:
        return {str(item) for item in values}
    test_ids = set(str(item) for item in data.get("test_sample_ids", []))
    if test_ids:
        return {case.sample_id for case in cases if case.sample_id not in test_ids}
    return None


def case_service_frame(case: MRCBenchCase) -> tuple[list[int], dict[str, dict[str, list[float]]]]:
    series = load_service_metric_series(case)
    timestamps = sorted({int(ts) for points in series.values() for ts, _ in points})
    if not timestamps:
        return [], {}
    index = {ts: idx for idx, ts in enumerate(timestamps)}
    by_service: dict[str, dict[str, list[float]]] = defaultdict(dict)
    for name, points in series.items():
        if "__" in name:
            service, metric = name.split("__", 1)
        else:
            service, metric = name, "value"
        service = canonical_service(service)
        if not service:
            continue
        values = [float("nan")] * len(timestamps)
        for ts, value in points:
            pos = index.get(int(ts))
            if pos is not None:
                values[pos] = float(value)
        by_service[service][metric] = fill_series(values)
    return timestamps, by_service


def fill_series(values: list[float]) -> list[float]:
    arr = np.asarray(values, dtype=float)
    if arr.size == 0:
        return []
    if np.all(np.isnan(arr)):
        return [0.0] * int(arr.size)
    valid = np.where(~np.isnan(arr))[0]
    first = int(valid[0])
    arr[:first] = arr[first]
    for idx in range(first + 1, arr.size):
        if np.isnan(arr[idx]):
            arr[idx] = arr[idx - 1]
    last_valid = float(arr[valid[-1]])
    arr[np.isnan(arr)] = last_valid
    return arr.astype(float).tolist()


def split_indices(timestamps: list[int], inject_time: int) -> tuple[list[int], list[int]]:
    pre = [idx for idx, ts in enumerate(timestamps) if ts < inject_time]
    post = [idx for idx, ts in enumerate(timestamps) if ts >= inject_time]
    if not pre:
        mid = max(1, len(timestamps) // 2)
        pre = list(range(mid))
        post = list(range(mid, len(timestamps)))
    if not post:
        post = list(range(max(0, len(timestamps) - max(1, len(pre))), len(timestamps)))
    return pre, post


def anomaly_scores(case: MRCBenchCase) -> tuple[dict[str, float], dict[str, Any]]:
    timestamps, by_service = case_service_frame(case)
    if not timestamps:
        return {}, {"timestamps": 0, "services": []}
    pre_idx, post_idx = split_indices(timestamps, case_inject_time(case))
    service_scores: dict[str, float] = {}
    metric_scores: dict[str, dict[str, float]] = defaultdict(dict)
    for service, metrics in by_service.items():
        scores: list[float] = []
        for metric, values in metrics.items():
            arr = np.asarray(values, dtype=float)
            if arr.size < 2:
                continue
            pre = arr[pre_idx]
            post = arr[post_idx]
            pre_std = float(np.nanstd(pre)) + 1e-6
            mean_shift = abs(float(np.nanmean(post)) - float(np.nanmean(pre))) / pre_std
            var_shift = abs(float(np.nanstd(post)) - float(np.nanstd(pre))) / pre_std
            peak_shift = max(0.0, float(np.nanmax(np.abs(post - float(np.nanmean(pre))))) / pre_std)
            score = max(mean_shift, 0.5 * var_shift, 0.25 * peak_shift)
            if math.isfinite(score):
                scores.append(score)
                metric_scores[service][metric] = score
        service_scores[service] = max(scores) if scores else 0.0
    return service_scores, {
        "timestamps": len(timestamps),
        "services": sorted(by_service),
        "metric_scores": metric_scores,
    }


def aggregate_service_series(case: MRCBenchCase) -> tuple[list[int], dict[str, list[float]]]:
    timestamps, by_service = case_service_frame(case)
    aggregated: dict[str, list[float]] = {}
    for service, metrics in by_service.items():
        arrays = [np.asarray(values, dtype=float) for values in metrics.values() if values]
        if not arrays:
            continue
        mat = np.vstack(arrays)
        for idx in range(mat.shape[0]):
            std = float(np.std(mat[idx])) + 1e-6
            mat[idx] = (mat[idx] - float(np.mean(mat[idx]))) / std
        aggregated[service] = np.mean(mat, axis=0).astype(float).tolist()
    return timestamps, aggregated


def granger_score(cause: list[float], effect: list[float], lag: int) -> float:
    try:
        from statsmodels.tsa.stattools import grangercausalitytests

        x = np.asarray(effect, dtype=float)
        y = np.asarray(cause, dtype=float)
        if len(x) <= lag * 3 + 2 or np.std(x) < 1e-8 or np.std(y) < 1e-8:
            return 0.0
        data = np.column_stack([x, y])
        result = grangercausalitytests(data, maxlag=lag, verbose=False)
        pvalue = float(result[lag][0]["ssr_ftest"][1])
        if not math.isfinite(pvalue) or pvalue <= 0:
            return 0.0
        return max(0.0, -math.log10(min(1.0, pvalue)))
    except Exception:
        return 0.0


def rank_dycause(case: MRCBenchCase, max_lag: int = 2) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    scores, details = anomaly_scores(case)
    timestamps, series = aggregate_service_series(case)
    if not scores:
        return [], details
    entry = max(scores.items(), key=lambda item: item[1])[0]
    causal: dict[str, float] = {}
    for service, values in series.items():
        if service == entry:
            causal[service] = 0.0
            continue
        causal[service] = granger_score(values, series.get(entry, []), max_lag)
    ranked = []
    for service, anomaly in scores.items():
        score = float(anomaly) * (1.0 + causal.get(service, 0.0))
        ranked.append({"candidate": service, "score": score, "anomaly": anomaly, "causal_to_entry": causal.get(service, 0.0)})
    ranked.sort(key=lambda item: item["score"], reverse=True)
    details.update({"entry_service": entry, "lag": max_lag, "mode": "granger_anomaly_adapter"})
    return ranked, details


def graph_distance_to_entry(entry: str, service: str) -> int | None:
    if entry == service:
        return 0
    edges = {(canonical_service(a), canonical_service(b)) for a, b in REC_SHOP_EDGES}
    undirected = edges | {(b, a) for a, b in edges}
    frontier = [(entry, 0)]
    seen = {entry}
    while frontier:
        cur, dist = frontier.pop(0)
        for left, right in undirected:
            if left != cur or right in seen:
                continue
            if right == service:
                return dist + 1
            seen.add(right)
            frontier.append((right, dist + 1))
    return None


def rank_nezha(case: MRCBenchCase) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    scores, details = anomaly_scores(case)
    if not scores:
        return [], details
    entry = max(scores.items(), key=lambda item: item[1])[0]
    ranked = []
    max_score = max(scores.values()) or 1.0
    for service, score in scores.items():
        distance = graph_distance_to_entry(entry, service)
        proximity = 1.0 / (1.0 + distance) if distance is not None else 0.25
        persistence = min(1.0, score / max_score)
        final = score * (0.75 + 0.25 * proximity) * (0.75 + 0.25 * persistence)
        ranked.append({"candidate": service, "score": final, "anomaly": score, "graph_distance": distance})
    ranked.sort(key=lambda item: item["score"], reverse=True)
    details.update({"entry_service": entry, "mode": "alarm_pattern_graph_adapter"})
    return ranked, details


class DiagFusionAdapter:
    def __init__(self, train_cases: list[MRCBenchCase]):
        self.root_mean: dict[str, float] = defaultdict(float)
        self.nonroot_mean: dict[str, float] = defaultdict(float)
        self.prior: dict[str, float] = defaultdict(float)
        self._fit(train_cases)

    def _fit(self, train_cases: list[MRCBenchCase]) -> None:
        root_vals: dict[str, list[float]] = defaultdict(list)
        nonroot_vals: dict[str, list[float]] = defaultdict(list)
        root_counts: dict[str, int] = defaultdict(int)
        seen_services: set[str] = set()
        for case in train_cases:
            scores, _ = anomaly_scores(case)
            roots = {canonical_service(item) for item in case.root_services}
            seen_services.update(scores)
            for service, score in scores.items():
                if service in roots:
                    root_vals[service].append(float(score))
                    root_counts[service] += 1
                else:
                    nonroot_vals[service].append(float(score))
        n = max(1, len(train_cases))
        for service in seen_services:
            self.root_mean[service] = float(np.mean(root_vals[service])) if root_vals[service] else 0.0
            self.nonroot_mean[service] = float(np.mean(nonroot_vals[service])) if nonroot_vals[service] else 0.0
            self.prior[service] = (root_counts[service] + 1.0) / (n + 2.0)

    def rank(self, case: MRCBenchCase) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        scores, details = anomaly_scores(case)
        ranked = []
        for service, score in scores.items():
            root_mean = self.root_mean.get(service, 0.0)
            nonroot_mean = self.nonroot_mean.get(service, 0.0)
            evidence = math.log((root_mean + 1.0) / (nonroot_mean + 1.0))
            prior = self.prior.get(service, 1.0 / max(1, len(scores)))
            final = float(score) * (1.0 + max(0.0, evidence)) + prior
            ranked.append(
                {
                    "candidate": service,
                    "score": final,
                    "anomaly": score,
                    "root_mean": root_mean,
                    "nonroot_mean": nonroot_mean,
                    "prior": prior,
                }
            )
        ranked.sort(key=lambda item: item["score"], reverse=True)
        details.update({"mode": "supervised_service_prototype_adapter", "train_cases": len(self.prior)})
        return ranked, details


def row_for_case(method: str, case: MRCBenchCase, ranking: list[dict[str, Any]], details: dict[str, Any], elapsed: float, k_values: list[int], error: str = "") -> dict[str, Any]:
    ranked_services = [str(item["candidate"]) for item in ranking]
    metric_row = score_ranking(ranked_services, case.root_services, k_values)
    return {
        "method": method,
        "sample_id": case.sample_id,
        "case_dir": str(case.case_dir),
        "root_count": case.root_count,
        "truth_services": "|".join(case.root_services),
        "pred_services": "|".join(unique_ranked_services(ranked_services)[: max(k_values)]),
        "answer_type": case.answer_type,
        "fault_category": case.category,
        "composition_type": case.composition,
        "interaction_pattern": case.interaction,
        "path_relation": case.path_relation,
        "elapsed_sec": round(elapsed, 6),
        "adapter_mode": str(details.get("mode", "")),
        "error": error,
        **metric_row,
    }


def run_method(method: str, cases: list[MRCBenchCase], train_cases: list[MRCBenchCase], out_dir: Path, k_values: list[int]) -> None:
    rows: list[dict[str, Any]] = []
    predictions: list[dict[str, Any]] = []
    diagfusion = DiagFusionAdapter(train_cases) if method == "diagfusion" else None
    for idx, case in enumerate(cases, start=1):
        start = time.time()
        try:
            if method == "dycause":
                ranking, details = rank_dycause(case)
            elif method == "nezha":
                ranking, details = rank_nezha(case)
            elif method == "diagfusion":
                assert diagfusion is not None
                ranking, details = diagfusion.rank(case)
            else:
                raise ValueError(f"Unsupported method: {method}")
            error = ""
        except Exception as exc:
            ranking = []
            details = {"mode": "failed"}
            error = f"{type(exc).__name__}: {exc}"
        elapsed = time.time() - start
        rows.append(row_for_case(method, case, ranking, details, elapsed, k_values, error))
        predictions.append(
            {
                "sample_id": case.sample_id,
                "truth_services": list(case.root_services),
                "ranking": ranking[:50],
                "details": details,
                "elapsed_sec": elapsed,
                "error": error,
            }
        )
        print(f"[{method} {idx}/{len(cases)}] {case.sample_id} top={rows[-1]['pred_services']} error={error}")
    write_csv(out_dir / "per_case.csv", rows)
    write_json(out_dir / "predictions.json", predictions)
    write_json(
        out_dir / "summary.json",
        {
            "method": method,
            "source": "MRCBench adapter for runnable baseline reproduction",
            "k_values": k_values,
            "r_definition": "R = number of ground-truth root causes for each case",
            "adapter_note": {
                "dycause": "Uses DyCause-style Granger causality from each service to the strongest anomalous entry service, combined with service anomaly scores.",
                "nezha": "Uses Nezha-style abnormal event/alarm scoring with RecShop service graph proximity.",
                "diagfusion": "Uses a supervised fold-specific service prototype adapter over MRCBench anomaly features.",
            }.get(method, ""),
            "summary": summarize(rows, k_values),
            "summary_by_root_count": summarize_by_group(rows, "root_count", k_values),
        },
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Run runnable MRCBench adapters for DiagFusion, Nezha, and DyCause.")
    parser.add_argument("--mrcbench-root", default="MRCBench/RecShop数据集")
    parser.add_argument("--output-root", default="MRCBench/results/recshop195_result/fold_runs/F0")
    parser.add_argument("--methods", default="diagfusion,nezha,dycause")
    parser.add_argument("--min-roots", type=int, default=1)
    parser.add_argument("--include-sample-ids", default=None)
    parser.add_argument("--metadata", default=None, help="Fold metadata. Used to infer training samples for DiagFusion.")
    parser.add_argument("--k", default="1,3,5")
    args = parser.parse_args()

    k_values = parse_k_values(args.k)
    all_cases = discover_cases(Path(args.mrcbench_root), min_roots=args.min_roots)
    sample_ids = load_sample_ids(Path(args.include_sample_ids)) if args.include_sample_ids else None
    cases = filter_cases_by_sample_ids(all_cases, sample_ids)
    train_ids = train_ids_from_metadata(Path(args.metadata), all_cases) if args.metadata else None
    train_cases = filter_cases_by_sample_ids(all_cases, train_ids) if train_ids else [case for case in all_cases if case.sample_id not in {c.sample_id for c in cases}]
    methods = [part.strip() for part in args.methods.split(",") if part.strip()]
    if not cases:
        raise ValueError("No test cases selected.")
    if not train_cases:
        train_cases = all_cases

    print(f"test_cases={len(cases)} train_cases={len(train_cases)} methods={methods}")
    for method in methods:
        run_method(method, cases, train_cases, Path(args.output_root) / method, k_values)


if __name__ == "__main__":
    main()
