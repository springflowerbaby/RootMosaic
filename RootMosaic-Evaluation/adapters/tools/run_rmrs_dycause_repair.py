"""Run repaired DyCause serially, preserving frozen folds and old outputs."""
from __future__ import annotations

import argparse
import csv
import json
import os
import sys
import time
from pathlib import Path

for name in ("OMP_NUM_THREADS", "MKL_NUM_THREADS", "OPENBLAS_NUM_THREADS", "NUMEXPR_NUM_THREADS"):
    os.environ[name] = "1"
os.environ["MPLBACKEND"] = "Agg"

BASE = Path(__file__).resolve().parents[1]
ROOT = BASE.parents[3]
sys.path.insert(0, str(BASE / "tools/dycause_runtime_compat"))
import sitecustomize  # noqa: E402,F401
from run_dycause_mrcbench import run_case  # noqa: E402
from mrcbench_common import discover_cases, score_ranking, unique_ranked_services, write_csv, write_json  # noqa: E402

OUT = ROOT / "outputs/rootmosaic_eval/rm_rs_dycause_repaired"
OLD = ROOT / "outputs/rootmosaic_eval/rm_rs_20261001"
DATA = BASE / "RM-RS/RecShop_M1_v1.0_345_20261001/traditional"
SOURCE = BASE / "baselines_src/DyCause"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--smoke", action="store_true")
    args = parser.parse_args()
    cases = {c.sample_id: c for c in discover_cases(DATA, min_roots=1)}
    expected = {f: json.loads((OLD / ("F%d/test_sample_ids.json" % f)).read_text()) for f in range(4)}
    assert set(cases) == set(sid for ids in expected.values() for sid in ids) and len(cases) == 345
    started = time.monotonic()
    if args.smoke:
        ids = ["mr1_m1-s15-k8s-v2-formal-r1-20260925000251",
               "mr2_m1-d01-k8s-v2-formal-r1-20260925222625",
               "mr2_m1-d01-k8s-v2-formal-r2-20260927073247"]
        predictions = [run_case(cases[sid], SOURCE, max_workers=1) for sid in ids]
        write_json(OUT / "smoke.json", predictions)
        for p in predictions:
            print(json.dumps(p), flush=True)
        assert not any(p["error"] for p in predictions)
        return
    completed = 0
    for fold, ids in expected.items():
        predictions, rows = [], []
        target = OUT / ("fold_runs/F%d/dycause" % fold)
        for sid in ids:
            case = cases[sid]
            pred = run_case(case, SOURCE, max_workers=1)
            predictions.append(pred)
            ranked = unique_ranked_services(item["candidate"] for item in pred["ranking"])
            rows.append({"sample_id": sid, "root_count": case.root_count,
                         "truth_services": "|".join(case.root_services), "pred_services": "|".join(ranked),
                         "error": pred["error"], "elapsed_sec": pred["elapsed_sec"],
                         "ranking": json.dumps(pred["ranking"]),
                         **score_ranking(ranked, case.root_services, (1, 3, 5))})
            completed += 1
            write_json(target / "predictions.partial.json", predictions)
            print("[%d/345] %s %.2fs error=%s top=%s" %
                  (completed, sid, pred["elapsed_sec"], pred["error"], "|".join(ranked[:5])), flush=True)
        write_json(target / "predictions.json", predictions)
        write_csv(target / "per_case.csv", rows)
        write_json(target / "summary.json", {"n": len(rows), "errors": sum(bool(r["error"]) for r in rows),
                                             "empty": sum(not r["pred_services"] for r in rows)})
    write_json(OUT / "protocol.json", {
        "method": "DyCause", "n": completed, "elapsed_sec": time.monotonic() - started,
        "max_workers": 1, "numerical_threads": 1, "internal_evaluation": False,
        "training": "unsupervised", "changed_input_or_ranking_parameters": False,
        "cache_policy": "new matrix/runtime/source fingerprint; no unverified legacy cache reuse",
        "root_labels": "external evaluator only; empty truth list passed to inference",
        "settings": {"before_length_max": 100, "after_length_max": 100, "step": 20, "lag": 5,
                     "topk_path": 60, "num_sel_node": 1, "mean_method": "arithmetic", "seed": 42},
        "limitations": ["Original latency/success-only input retained; root candidates can be absent",
                        "Original frontend selection retained", "Empty algorithm rankings are not filled"]})
    print("FINISHED elapsed_sec=%.2f" % (time.monotonic() - started), flush=True)


if __name__ == "__main__":
    main()
