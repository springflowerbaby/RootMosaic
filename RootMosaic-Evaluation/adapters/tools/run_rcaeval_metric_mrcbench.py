from __future__ import annotations

import argparse
import ast
import csv
import importlib
import inspect
import json
import os
import sys
import tempfile
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Callable

import pandas as pd
import networkx as nx
import numpy as np

from mrcbench_common import (
    case_inject_time,
    discover_cases,
    filter_cases_by_sample_ids,
    load_service_metric_series,
    load_sample_ids,
    rank_metrics_to_services,
    score_ranking,
    summarize,
    summarize_by_group,
    unique_ranked_services,
    write_csv,
    write_json,
)


def parse_k_values(text: str) -> list[int]:
    return [int(part.strip()) for part in text.split(",") if part.strip()]


def ensure_scipy_compat() -> None:
    try:
        import scipy.misc  # type: ignore
        from scipy.special import factorial as scipy_factorial  # type: ignore

        if not hasattr(scipy.misc, "factorial"):
            scipy.misc.factorial = scipy_factorial  # type: ignore[attr-defined]
    except Exception:
        pass


def ensure_sklearn_compat() -> None:
    try:
        import sklearn.preprocessing as preprocessing  # type: ignore

        if hasattr(preprocessing, "KBinsDiscretizer"):
            return

        class CompatKBinsDiscretizer:
            def __init__(self, n_bins=5, encode="ordinal", strategy="quantile"):
                self.n_bins = int(n_bins)
                self.encode = encode
                self.strategy = strategy
                self.bin_edges_: list[np.ndarray] = []

            def fit(self, x):
                values = np.asarray(x, dtype=float)
                if values.ndim == 1:
                    values = values.reshape(-1, 1)
                self.bin_edges_ = []
                for col in range(values.shape[1]):
                    column = values[:, col]
                    column = column[np.isfinite(column)]
                    if column.size == 0:
                        self.bin_edges_.append(np.asarray([], dtype=float))
                        continue
                    percentiles = np.linspace(0.0, 100.0, self.n_bins + 1)[1:-1]
                    edges = np.unique(np.percentile(column, percentiles))
                    self.bin_edges_.append(edges.astype(float))
                return self

            def transform(self, x):
                values = np.asarray(x, dtype=float)
                if values.ndim == 1:
                    values = values.reshape(-1, 1)
                out = np.zeros_like(values, dtype=float)
                for col, edges in enumerate(self.bin_edges_):
                    col_values = values[:, col]
                    col_values = np.where(np.isfinite(col_values), col_values, 0.0)
                    out[:, col] = np.searchsorted(edges, col_values, side="right")
                return out

            def fit_transform(self, x):
                return self.fit(x).transform(x)

        preprocessing.KBinsDiscretizer = CompatKBinsDiscretizer  # type: ignore[attr-defined]
    except Exception:
        pass


def series_to_dataframe(metric_series: dict[str, list[list[float]]]) -> pd.DataFrame:
    by_time: dict[int, dict[str, float]] = {}
    for metric_name, points in metric_series.items():
        for ts, value in points:
            by_time.setdefault(int(ts), {"time": int(ts)})[metric_name] = float(value)

    rows = [by_time[ts] for ts in sorted(by_time)]
    if not rows:
        return pd.DataFrame(columns=["time"])
    df = pd.DataFrame(rows)
    df = df.sort_values("time").reset_index(drop=True)
    metric_cols = [col for col in df.columns if col != "time"]
    if metric_cols:
        df[metric_cols] = df[metric_cols].ffill().bfill().fillna(0.0)
    return df


def sample_evenly(frame: pd.DataFrame, limit: int) -> pd.DataFrame:
    if limit <= 0 or len(frame) <= limit:
        return frame
    indices = np.linspace(0, len(frame) - 1, num=limit, dtype=int)
    return frame.iloc[np.unique(indices)]


def balanced_time_sample(df: pd.DataFrame, inject_time: int, max_points: int | None) -> pd.DataFrame:
    if not max_points or len(df) <= max_points:
        return df
    normal = df[df["time"] < inject_time]
    anomalous = df[df["time"] >= inject_time]
    normal_limit = max_points // 2
    anomalous_limit = max_points - normal_limit
    sampled = pd.concat(
        [sample_evenly(normal, normal_limit), sample_evenly(anomalous, anomalous_limit)],
        ignore_index=True,
    )
    return sampled.sort_values("time").reset_index(drop=True)


def select_shifted_metric_columns(df: pd.DataFrame, inject_time: int, max_metrics: int | None) -> pd.DataFrame:
    if not max_metrics:
        return df
    metric_cols = [col for col in df.columns if col != "time"]
    if len(metric_cols) <= max_metrics:
        return df

    values = df[metric_cols].replace([np.inf, -np.inf], np.nan).ffill().bfill().fillna(0.0)
    normal = values[df["time"] < inject_time]
    anomalous = values[df["time"] >= inject_time]
    if normal.empty or anomalous.empty:
        kept = metric_cols[:max_metrics]
        return df[["time", *kept]]

    spread = values.std(axis=0).replace(0.0, np.nan)
    scores = ((anomalous.mean(axis=0) - normal.mean(axis=0)).abs() / spread).replace(
        [np.inf, -np.inf], np.nan
    ).fillna(0.0)
    kept = scores.sort_values(ascending=False).head(max_metrics).index.tolist()
    return df[["time", *kept]]


def import_method(method: str, rcaeval_root: Path) -> Callable[..., dict[str, Any]]:
    # Preload binary dependencies from the active interpreter before exposing the
    # archived py39 vendor directory, whose pure-Python causal-learn code is used.
    ensure_scipy_compat()
    ensure_sklearn_compat()
    import matplotlib  # noqa: F401

    sys.path.insert(0, str(rcaeval_root))
    sys.path.insert(0, str(rcaeval_root / "lib"))
    if method == "e_diagnosis":
        vendor_root = rcaeval_root.parent.parent / ".vendor_rcaeval_py39"
        if vendor_root.exists():
            sys.path.append(str(vendor_root))
        from RCAEval.io.time_series import preprocess

        # The package __init__ eagerly imports unrelated methods whose archived
        # binary dependencies are unavailable in this runtime.
        source_path = rcaeval_root / "RCAEval" / "e2e" / "__init__.py"
        source = ast.parse(source_path.read_text(encoding="utf-8"), filename=str(source_path))
        definition = next(
            (node for node in source.body if isinstance(node, ast.FunctionDef) and node.name == "e_diagnosis"),
            None,
        )
        if definition is None:
            raise ImportError(f"e_diagnosis not found in {source_path}")
        namespace: dict[str, Any] = {"os": os, "preprocess": preprocess}
        exec(compile(ast.Module(body=[definition], type_ignores=[]), str(source_path), "exec"), namespace)
        return namespace["e_diagnosis"]
    if method == "rcd":
        vendor_root = rcaeval_root.parent.parent / ".vendor_rcaeval_py39"
        if vendor_root.exists():
            sys.path.insert(0, str(vendor_root))
        module_path = rcaeval_root / "RCAEval" / "e2e" / "rcd.py"
        spec = importlib.util.spec_from_file_location("mrcbench_rcd", module_path)
        if spec is None or spec.loader is None:
            raise ImportError(f"Cannot load RCD module from {module_path}")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        patch_causallearn_for_rcd()
        return module.rcd
    if method == "causalrca":
        # Load directly to avoid RCAEval.e2e.__init__, which imports causal-learn
        # methods that are not needed by CausalRCA in the Python 3.10 runtime.
        module_path = rcaeval_root / "RCAEval" / "e2e" / "causalrca.py"
        spec = importlib.util.spec_from_file_location("mrcbench_causalrca", module_path)
        if spec is None or spec.loader is None:
            raise ImportError(f"Cannot load CausalRCA module from {module_path}")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module.causalrca

    module_name = {
        "circa": "RCAEval.e2e.circa",
        "run": "RCAEval.e2e.run",
    }.get(method)
    if module_name is None:
        raise ValueError(f"Unsupported method: {method}")
    module = importlib.import_module(module_name)
    return getattr(module, method)


def patch_causallearn_for_rcd() -> None:
    from causallearn.utils.PCUtils import SkeletonDiscovery

    def ensure_local_skeleton_discovery() -> None:
        if hasattr(SkeletonDiscovery, "local_skeleton_discovery"):
            return

        def compat_local_skeleton_discovery(data, f_node, alpha, indep_test, *args, labels=None, verbose=False, **kwargs):
            return SkeletonDiscovery.skeleton_discovery(
                data,
                alpha,
                indep_test,
                *args,
                labels=labels,
                verbose=verbose,
                show_progress=False,
            )

        SkeletonDiscovery.local_skeleton_discovery = compat_local_skeleton_discovery  # type: ignore[attr-defined]

    original = SkeletonDiscovery.skeleton_discovery
    if getattr(original, "_mrcbench_compat", False):
        ensure_local_skeleton_discovery()
        return

    signature = inspect.signature(original)
    if "labels" in signature.parameters:
        ensure_local_skeleton_discovery()
        return

    def compat_skeleton_discovery(data, alpha, indep_test, *args, labels=None, **kwargs):
        label_names = None
        if labels is not None and "node_names" not in kwargs:
            label_names = [labels[idx] for idx in sorted(labels)]
            kwargs["node_names"] = label_names
        if isinstance(indep_test, str):
            from causallearn.utils.cit import CIT

            indep_test = CIT(data, method=indep_test)
        cg = original(data, alpha, indep_test, *args, **kwargs)
        if not hasattr(cg, "no_ci_tests"):
            cg.no_ci_tests = 0
        if not hasattr(cg, "mi"):
            cg.mi = []
        if not hasattr(cg, "p_values"):
            cg.p_values = np.ones((data.shape[1], data.shape[1]))
        if label_names is not None:
            original_to_nx = cg.to_nx_graph

            def compat_to_nx_graph():
                original_to_nx()
                mapping = {
                    idx: name
                    for idx, name in enumerate(label_names)
                    if idx in getattr(cg, "nx_graph", nx.DiGraph()).nodes
                }
                cg.nx_graph = nx.relabel_nodes(cg.nx_graph, mapping, copy=True)
                return cg.nx_graph

            cg.to_nx_graph = compat_to_nx_graph
        return cg

    compat_skeleton_discovery._mrcbench_compat = True  # type: ignore[attr-defined]
    SkeletonDiscovery.skeleton_discovery = compat_skeleton_discovery
    ensure_local_skeleton_discovery()


def run_one_method(
    method: str,
    func: Callable[..., dict[str, Any]],
    df: pd.DataFrame,
    inject_time: int,
    tmp_dir: Path,
    rcd_max_points: int | None = None,
    causalrca_max_points: int | None = None,
    causalrca_max_metrics: int | None = None,
    causalrca_epochs: int | None = None,
    causalrca_k_max_iter: int | None = None,
) -> dict[str, Any]:
    if method == "run":
        data_path = tmp_dir / "mrcbench_run_input.csv"
        df.to_csv(data_path, index=False)
        args = SimpleNamespace(root_path=str(tmp_dir), data_path=data_path.name)
        return func(df, inject_time=inject_time, dataset="mrcbench", args=args)
    if method == "rcd":
        rcd_df = balanced_time_sample(df.copy(), inject_time, rcd_max_points)
        return func(rcd_df, inject_time=inject_time, dataset="mrcbench", localized=True)
    if method == "causalrca":
        causal_df = select_shifted_metric_columns(df.copy(), inject_time, causalrca_max_metrics)
        causal_df = balanced_time_sample(causal_df, inject_time, causalrca_max_points)
        config = func.__globals__.get("CONFIG")
        old_epochs = getattr(config, "epochs", None) if config is not None else None
        old_k_max_iter = getattr(config, "k_max_iter", None) if config is not None else None
        try:
            if config is not None and causalrca_epochs is not None:
                config.epochs = int(causalrca_epochs)
            if config is not None and causalrca_k_max_iter is not None:
                config.k_max_iter = int(causalrca_k_max_iter)
            return func(causal_df, inject_time=inject_time, dataset="mrcbench")
        finally:
            if config is not None and old_epochs is not None:
                config.epochs = old_epochs
            if config is not None and old_k_max_iter is not None:
                config.k_max_iter = old_k_max_iter
    return func(df.copy(), inject_time=inject_time, dataset="mrcbench")


def load_existing_rows(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    with path.open("r", encoding="utf-8-sig", newline="") as fr:
        return list(csv.DictReader(fr))


def load_existing_predictions(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    data = json.loads(path.read_text(encoding="utf-8"))
    return data if isinstance(data, list) else []


def main() -> None:
    parser = argparse.ArgumentParser(description="Run RCAEval metric-based baselines on MRCBench cases.")
    parser.add_argument("--mrcbench-root", default="MRCBench/Recshop")
    parser.add_argument("--rcaeval-root", default="MRCBench/baselines_src/RCAEval")
    parser.add_argument("--output-root", default="MRCBench/results")
    parser.add_argument(
        "--methods",
        default="circa,rcd,e_diagnosis,causalrca,run",
        help="Comma-separated RCAEval metric methods.",
    )
    parser.add_argument("--min-roots", type=int, default=1)
    parser.add_argument("--max-cases", type=int, default=None)
    parser.add_argument("--include-sample-ids", default=None)
    parser.add_argument("--k", default="1,3,5")
    parser.add_argument("--rcd-max-points", type=int, default=120)
    parser.add_argument("--causalrca-max-points", type=int, default=None)
    parser.add_argument("--causalrca-max-metrics", type=int, default=None)
    parser.add_argument("--causalrca-epochs", type=int, default=None)
    parser.add_argument("--causalrca-k-max-iter", type=int, default=None)
    parser.add_argument("--resume", action="store_true")
    args = parser.parse_args()

    root = Path(args.mrcbench_root)
    rcaeval_root = Path(args.rcaeval_root).resolve()
    output_root = Path(args.output_root)
    k_values = parse_k_values(args.k)
    methods = [part.strip() for part in args.methods.split(",") if part.strip()]
    cases = discover_cases(root, min_roots=args.min_roots, max_cases=args.max_cases)
    cases = filter_cases_by_sample_ids(cases, load_sample_ids(Path(args.include_sample_ids)) if args.include_sample_ids else None)

    for method in methods:
        func = import_method(method, rcaeval_root)
        out_dir = output_root / method
        rows: list[dict[str, Any]] = []
        predictions: list[dict[str, Any]] = []
        completed_sample_ids: set[str] = set()

        if args.resume:
            rows = load_existing_rows(out_dir / "per_case.partial.csv") or load_existing_rows(out_dir / "per_case.csv")
            predictions = load_existing_predictions(out_dir / "predictions.partial.json") or load_existing_predictions(
                out_dir / "predictions.json"
            )
            completed_sample_ids = {str(row.get("sample_id")) for row in rows if row.get("sample_id")}
            if completed_sample_ids:
                print(
                    f"[{method}] resume: loaded {len(completed_sample_ids)} completed cases from {out_dir}",
                    flush=True,
                )

        with tempfile.TemporaryDirectory(prefix=f"mrcbench_{method}_") as tmp:
            tmp_dir = Path(tmp)
            for idx, case in enumerate(cases, start=1):
                if case.sample_id in completed_sample_ids:
                    print(f"[{method} {idx}/{len(cases)}] skip completed {case.sample_id}", flush=True)
                    continue
                start = time.time()
                df = series_to_dataframe(load_service_metric_series(case))
                inject_time = case_inject_time(case)
                try:
                    result = run_one_method(
                        method,
                        func,
                        df,
                        inject_time,
                        tmp_dir,
                        rcd_max_points=args.rcd_max_points,
                        causalrca_max_points=args.causalrca_max_points,
                        causalrca_max_metrics=args.causalrca_max_metrics,
                        causalrca_epochs=args.causalrca_epochs,
                        causalrca_k_max_iter=args.causalrca_k_max_iter,
                    )
                    ranks = list(result.get("ranks") or [])
                    service_scores = rank_metrics_to_services(
                        [{"candidate": rank, "score": float(len(ranks) - pos)} for pos, rank in enumerate(ranks)]
                    )
                    ranked_services = [item["candidate"] for item in service_scores]
                    error = ""
                except Exception as exc:
                    ranks = []
                    service_scores = []
                    ranked_services = []
                    error = f"{type(exc).__name__}: {exc}"

                elapsed = time.time() - start
                metric_row = score_ranking(ranked_services, case.root_services, k_values)
                row = {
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
                    "error": error,
                    **metric_row,
                }
                rows.append(row)
                predictions.append(
                    {
                        "sample_id": case.sample_id,
                        "truth_services": list(case.root_services),
                        "ranking": service_scores,
                        "raw_ranks": ranks[:50],
                        "elapsed_sec": elapsed,
                        "error": error,
                    }
                )
                write_csv(out_dir / "per_case.partial.csv", rows)
                write_json(out_dir / "predictions.partial.json", predictions)
                print(
                    f"[{method} {idx}/{len(cases)}] {case.sample_id} "
                    f"top={row['pred_services']} error={error}",
                    flush=True,
                )

        summary = summarize(rows, k_values)
        summary_by_root_count = summarize_by_group(rows, "root_count", k_values)
        write_csv(out_dir / "per_case.csv", rows)
        write_json(out_dir / "predictions.json", predictions)
        write_json(
            out_dir / "summary.json",
            {
                "method": method,
                "source": "RCAEval",
                "k_values": k_values,
                "rcd_max_points": args.rcd_max_points if method == "rcd" else None,
                "causalrca_max_points": args.causalrca_max_points if method == "causalrca" else None,
                "causalrca_max_metrics": args.causalrca_max_metrics if method == "causalrca" else None,
                "causalrca_epochs": args.causalrca_epochs if method == "causalrca" else None,
                "causalrca_k_max_iter": args.causalrca_k_max_iter if method == "causalrca" else None,
                "r_definition": "R = number of ground-truth root causes for each case",
                "summary": summary,
                "summary_by_root_count": summary_by_root_count,
            },
        )
        print(f"{method} summary:")
        print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
