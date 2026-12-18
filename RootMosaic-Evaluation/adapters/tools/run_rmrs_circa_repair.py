"""Sequential, bounded CIRCA execution with explicit numerical/input repairs."""
from __future__ import annotations

import argparse
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import time
import traceback

for name in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS", "NUMEXPR_NUM_THREADS"):
    os.environ[name] = "1"
os.environ["PYTHONWARNINGS"] = "ignore"
os.environ["MPLBACKEND"] = "Agg"

BASE = Path(__file__).resolve().parents[1]
ROOT = BASE.parents[3]
DATA = BASE / "RM-RS/RecShop_M1_v1.0_345_20261001/traditional"
OUT = ROOT / "outputs/rootmosaic_eval/rm_rs_remaining_repaired"
FOLDS = ROOT / "outputs/rootmosaic_eval/rm_rs_20261001"


def register_fast_fisherz():
    import numpy as np
    from causallearn.utils.cit import FisherZ, register_ci_test

    class FastFisherZ(FisherZ):
        def __call__(self, x, y, condition_set=None):
            xs, ys, conditions, key = self.get_formatted_XYZ_and_cachekey(x, y, condition_set)
            if key in self.pvalue_cache:
                return self.pvalue_cache[key]
            x, y = xs[0], ys[0]
            corr = self.correlation_matrix
            if not conditions:
                r = corr[x, y]
            elif len(conditions) == 1:
                z = conditions[0]
                denominator = math.sqrt(abs((1 - corr[x, z] ** 2) * (1 - corr[y, z] ** 2)))
                r = (corr[x, y] - corr[x, z] * corr[y, z]) / denominator
            else:
                variables = xs + ys + conditions
                inverse = np.linalg.inv(corr[np.ix_(variables, variables)])
                r = -inverse[0, 1] / math.sqrt(abs(inverse[0, 0] * inverse[1, 1]))
            r = min(abs(r), 1 - np.finfo(float).eps)
            statistic = math.sqrt(self.sample_size - len(conditions) - 3) * math.atanh(r)
            p = math.erfc(statistic / math.sqrt(2))
            self.pvalue_cache[key] = p
            return p

    register_ci_test("rmrs_fast_fisherz", FastFisherZ)
    return FastFisherZ


def child(case_dir, output, max_k, metric_profile):
    import faulthandler
    faulthandler.dump_traceback_later(45, repeat=True)
    import numpy as np
    from scipy.linalg import qr
    from mrcbench_common import discover_cases, load_service_metric_series, case_inject_time
    from run_rcaeval_metric_mrcbench import series_to_dataframe, import_method

    started = time.monotonic()
    result = {"ranking": [], "error": ""}
    try:
        case = discover_cases(Path(case_dir), min_roots=1)[0]
        frame = series_to_dataframe(load_service_metric_series(case))
        metrics = frame.drop(columns=["time"])
        if metric_profile == "core":
            core = {"container_cpu_usage_cores", "container_memory_working_set_bytes",
                    "http_server_mean_latency_ms", "request_duration_ms", "query_mean_latency_ms"}
            metrics = metrics[[name for name in metrics if name.split("__", 1)[-1] in core]]
        variable = metrics.loc[:, metrics.std() > 0]
        standardized = (variable - variable.mean()) / variable.std()
        # Pivoted QR removes deterministic linear dependencies without using labels.
        _, r, pivots = qr(standardized.to_numpy(), mode="economic", pivoting=True)
        diagonal = np.abs(np.diag(r))
        tolerance = max(standardized.shape) * np.finfo(float).eps * diagonal.max()
        rank = int(np.sum(diagonal > tolerance))
        kept_indices = sorted(pivots[:rank])
        kept = variable.columns[kept_indices].tolist()
        if len(kept) < 2:
            raise ValueError("Fewer than two linearly independent varying metrics")
        aliased = {name: "{}_m{:04d}".format(name.split("__", 1)[0], i)
                   for i, name in enumerate(kept)}
        reverse = {alias: original for original, alias in aliased.items()}
        inp = frame[["time"] + kept].rename(columns=aliased)
        print(f"INPUT rows={len(frame)} varying={len(variable.columns)} independent={len(kept)}", flush=True)
        func = import_method("circa", BASE / "baselines_src/RCAEval")
        raw = next(cell.cell_contents for cell in func.__closure__ if callable(cell.cell_contents))
        from causallearn.search.ConstraintBased.PC import pc
        register_fast_fisherz()

        def build_graph(data, **kwargs):
            graph_start = time.monotonic()
            print(f"PC_START max_k={max_k}", flush=True)
            graph = pc(data.to_numpy(dtype=float), node_names=data.columns.tolist(),
                       show_progress=False, max_k=max_k, indep_test="rmrs_fast_fisherz")
            print(f"PC_DONE seconds={time.monotonic() - graph_start:.1f}", flush=True)
            return graph.G.graph

        raw.__globals__["pc_default"] = build_graph
        np.random.seed(0)
        response = raw(inp, inject_time=case_inject_time(case), dataset="mrcbench")
        ranks = response["ranks"]
        if any(name not in reverse for name in ranks):
            raise ValueError("Unmapped CIRCA output metric")
        from mrcbench_common import rank_metrics_to_services
        result.update({
            "ranking": rank_metrics_to_services([
                {"candidate": reverse[name], "score": float(len(ranks) - i)}
                for i, name in enumerate(ranks)]),
            "raw_ranks": [reverse[name] for name in ranks],
            "input_shape": list(frame.shape), "variable_metrics": len(variable.columns),
            "independent_metrics": len(kept),
            "removed_dependent_metrics": [name for name in variable if name not in kept],
            "graph_edges": int(np.count_nonzero(response["adj"])),
            "pc_max_k": max_k,
            "metric_profile": metric_profile,
        })
        if not ranks:
            raise ValueError("CIRCA returned no scored metrics")
    except Exception as exc:
        result["error"] = "{}: {}".format(type(exc).__name__, exc)
        result["traceback"] = traceback.format_exc()
    result["elapsed_sec"] = time.monotonic() - started
    Path(output).write_text(json.dumps(result, indent=2), encoding="utf-8")
    faulthandler.cancel_dump_traceback_later()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--child")
    parser.add_argument("--result")
    parser.add_argument("--max-cases", type=int)
    parser.add_argument("--probe", action="store_true")
    parser.add_argument("--retry-errors", action="store_true")
    parser.add_argument("--timeout", type=int, default=180)
    parser.add_argument("--max-k", type=int)
    parser.add_argument("--metric-profile", choices=["all", "core"], default="all")
    parser.add_argument("--output", type=Path, default=OUT)
    args = parser.parse_args()
    if args.child:
        child(args.child, args.result, args.max_k, args.metric_profile)
        return
    from mrcbench_common import discover_cases, score_ranking, summarize, summarize_by_group, write_csv, write_json
    import psutil

    cases = discover_cases(DATA, min_roots=1)
    fold_by_id = {}
    for fold in range(4):
        for sid in json.loads((FOLDS / f"F{fold}/test_sample_ids.json").read_text()):
            fold_by_id[sid] = fold
    cases.sort(key=lambda case: (fold_by_id[case.sample_id], case.sample_id))
    if args.probe:
        cases = [next(case for case in cases if case.root_count == count)
                 for count in (1, 2, 3)]
    if args.max_cases:
        cases = cases[:args.max_cases]
    cache = args.output / "circa_cases"
    cache.mkdir(parents=True, exist_ok=True)
    protocol = {
        "source": "RCAEval CIRCA PC + RHT", "threads": 1, "case_parallelism": 1,
        "preprocessing": "drop constants and pivoted-QR dependent columns; reversible metric names",
        "pc_max_k": args.max_k, "timeout_sec": args.timeout,
        "metric_profile": args.metric_profile,
        "no_exception_to_dummy_ranking": True,
    }
    protocol_path = args.output / "circa_protocol.json"
    if protocol_path.exists() and json.loads(protocol_path.read_text()) != protocol:
        raise ValueError("Output directory has a different CIRCA protocol; use a new directory")
    write_json(protocol_path, protocol)
    by_fold = {fold: [] for fold in range(4)}
    for index, case in enumerate(cases, 1):
        result_path = cache / (case.sample_id + ".json")
        print(f"START {index}/{len(cases)} {case.sample_id}", flush=True)
        retry = args.retry_errors and result_path.exists() and json.loads(result_path.read_text()).get("error")
        if not result_path.exists() or retry:
            cmd = [sys.executable, str(Path(__file__).resolve()), "--child", str(case.case_dir),
                   "--result", str(result_path), "--metric-profile", args.metric_profile]
            if args.max_k is not None:
                cmd += ["--max-k", str(args.max_k)]
            with (cache / (case.sample_id + ".log")).open("w", encoding="utf-8") as log:
                started = time.monotonic()
                proc = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT)
                if os.name == "nt":
                    psutil.Process(proc.pid).nice(psutil.BELOW_NORMAL_PRIORITY_CLASS)
                try:
                    proc.wait(timeout=args.timeout)
                except subprocess.TimeoutExpired:
                    parent = psutil.Process(proc.pid)
                    for process in reversed(parent.children(recursive=True)):
                        try:
                            process.kill()
                        except psutil.NoSuchProcess:
                            pass
                    proc.kill()
                    proc.wait()
                    write_json(result_path, {"ranking": [], "error": f"TimeoutError: {args.timeout}s",
                                             "elapsed_sec": time.monotonic() - started})
                if not result_path.exists():
                    write_json(result_path, {"ranking": [], "error": f"ChildProcessError: {proc.returncode}",
                                             "elapsed_sec": time.monotonic() - started})
        pred = json.loads(result_path.read_text(encoding="utf-8"))
        ranked = [item["candidate"] for item in pred["ranking"]]
        fold = fold_by_id[case.sample_id]
        row = {"method": "circa", "sample_id": case.sample_id, "root_count": case.root_count,
               "truth_services": "|".join(case.root_services), "pred_services": "|".join(ranked[:5]),
               "answer_type": case.answer_type, "fault_category": case.category,
               "composition_type": case.composition, "interaction_pattern": case.interaction,
               "path_relation": case.path_relation, "elapsed_sec": pred["elapsed_sec"],
               "error": pred["error"], **score_ranking(ranked, case.root_services, [1, 3, 5])}
        by_fold[fold].append(row)
        directory = args.output / f"fold_runs/F{fold}/circa"
        write_csv(directory / "per_case.csv", by_fold[fold])
        write_json(directory / "summary.json", {"method": "circa", "summary": summarize(by_fold[fold], [1, 3, 5]),
                   "summary_by_root_count": summarize_by_group(by_fold[fold], "root_count", [1, 3, 5])})
        print(f"DONE {index}/{len(cases)} seconds={pred['elapsed_sec']:.1f} top={row['pred_services']} error={row['error']}", flush=True)


if __name__ == "__main__":
    main()
