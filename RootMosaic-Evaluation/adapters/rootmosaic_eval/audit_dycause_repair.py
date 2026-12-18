"""Validate the serial DyCause rerun against frozen folds and previous predictions."""
import csv
import json
import math
from collections import Counter
from pathlib import Path

from .io_utils import read_json, sha256_file, write_json
from .metrics import score_ranking

ROOT = Path(__file__).resolve().parents[1]
BASE = ROOT / "workspace/trainticket/datasets/k8s-v3.1-main"
OLD = ROOT / "outputs/rootmosaic_eval/rm_rs_20261001"
OUT = ROOT / "outputs/rootmosaic_eval/rm_rs_dycause_repaired"


def read_csv(path):
    with path.open(encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def main():
    all_rows, previous, predictions = [], [], []
    for fold in range(4):
        expected = set(read_json(OLD / f"F{fold}/test_sample_ids.json"))
        target = OUT / f"fold_runs/F{fold}/dycause"
        rows = read_csv(target / "per_case.csv")
        full = read_json(target / "predictions.json")
        assert len(rows) == len(full) == len(expected)
        assert {r["sample_id"] for r in rows} == {r["sample_id"] for r in full} == expected
        all_rows.extend(rows)
        predictions.extend(full)
        previous.extend(read_csv(OLD / f"fold_runs/F{fold}/dycause/per_case.csv"))
    before = {r["sample_id"]: r for r in previous}
    current = {r["sample_id"]: r for r in all_rows}
    full = {r["sample_id"]: r for r in predictions}
    assert len(before) == len(current) == len(full) == len(all_rows) == 345
    errors, changed, metric_changes, partial_candidates, absent_candidates, recovered = [], [], [], [], [], []
    score_mismatches = []
    for sid, row in current.items():
        old, pred = before[sid], full[sid]
        assert row["truth_services"] == old["truth_services"]
        assert pred["max_workers"] == 1 and pred["internal_evaluation"] is False
        ranking = [r["candidate"] for r in pred["ranking"]]
        assert len(ranking) == len(set(ranking)) and "|".join(ranking) == row["pred_services"]
        assert all(math.isfinite(r["score"]) for r in pred["ranking"])
        truth = row["truth_services"].split("|")
        metrics = score_ranking(ranking, truth)
        for metric, value in metrics.items():
            assert math.isclose(value, float(row[metric]), abs_tol=1e-12)
        if row["error"]:
            errors.append(sid)
        if old["error"] and not row["error"]:
            recovered.append(sid)
        if not old["error"]:
            if old["pred_services"] != row["pred_services"]:
                changed.append(sid)
            old_rank = json.loads(old["ranking"])
            if len(old_rank) != len(pred["ranking"]) or any(
                    a["candidate"] != b["candidate"] or not math.isclose(float(a["score"]), float(b["score"]), abs_tol=1e-10)
                    for a, b in zip(old_rank, pred["ranking"])):
                score_mismatches.append(sid)
        if any(not math.isclose(float(old[k]), v, abs_tol=1e-12) for k, v in metrics.items()):
            metric_changes.append(sid)
        missing = set(truth) - set(pred["candidates"])
        if missing:
            partial_candidates.append(sid)
        if not set(truth) & set(pred["candidates"]):
            absent_candidates.append(sid)
    assert not errors, errors
    assert len(recovered) == sum(bool(r["error"]) for r in previous) == 95
    assert not changed and not score_mismatches, (changed, score_mismatches)
    report = {
        "complete": True, "n": 345, "errors_before": 95, "errors_after": len(errors),
        "previous_errors_resolved": len(recovered), "empty_before": sum(not r["pred_services"] for r in previous),
        "empty_after": sum(not r["pred_services"] for r in all_rows),
        "previous_error_cases_with_nonempty_rankings": sum(bool(current[sid]["pred_services"]) for sid in recovered),
        "nonerror_rankings_compared": sum(not r["error"] for r in previous),
        "nonerror_ranking_changes": changed, "nonerror_score_changes": score_mismatches,
        "cases_with_metric_changes": metric_changes,
        "some_roots_absent_from_input_candidates": len(partial_candidates),
        "all_roots_absent_from_input_candidates": len(absent_candidates),
        "all_previous_errors_had_no_root_candidates": set(recovered) == set(absent_candidates),
        "candidate_count_distribution": dict(Counter(len(r["candidates"]) for r in predictions)),
        "pooled_metrics": {k: sum(float(r[k]) for r in all_rows) / len(all_rows)
                           for k in ("Hit@1", "Hit@3", "Recall@R", "FullHit@R", "NDCG@R")},
        "runtime": read_json(OUT / "protocol.json"),
        "source_sha256": {str(p.relative_to(ROOT)): sha256_file(p) for p in [
            BASE / "tools/run_dycause_mrcbench.py", BASE / "tools/run_rmrs_dycause_repair.py",
            BASE / "tools/dycause_runtime_compat/sitecustomize.py", BASE / "baselines_src/DyCause/main_dycause.py"]},
    }
    write_json(OUT / "audit.json", report)
    minutes = report["runtime"]["elapsed_sec"] / 60
    notes = ["# DyCause: Single-Worker Repair and Rerun", "",
             "## Repair", "",
             "The legacy run failed after inference in prCal: its denominator is min(len(rightOne), k). "
             "When none of a case's root entities occurs in the latency/success input candidates, "
             "rightOne is empty. The resulting ZeroDivisionError discarded the captured ranking.", "",
             "Benchmark inference now sets evaluate_metrics=False and passes an empty root list. "
             "The external evaluator retains the full root entity set, including roots absent from "
             "the model's candidates. No candidate is fabricated and no root is dropped from evaluation.", "",
             "The internal executor now honors max_workers. The rerun used one worker, one numerical "
             "thread, and the existing legacy dependency compatibility shim. Input feature selection, "
             "frontend selection, causal graph settings and ranking settings were not altered.", "",
             "## Verified Results", "",
             f"- Frozen four-fold coverage: 345/345; execution errors: 95 -> {len(errors)}.",
             f"- All 250 previously non-error rankings and their scores were compared: {len(changed)} ranking changes, {len(score_mismatches)} score changes.",
             f"- Nonempty rankings recovered from former errors: {report['previous_error_cases_with_nonempty_rankings']}.",
             f"- Empty rankings after repair: {report['empty_after']}; retained as misses, not execution failures.",
             f"- Cases with changed evaluation metrics: {len(metric_changes)}.",
             f"- Actual serial batch time: {minutes:.2f} minutes, excluding diagnosis and smoke tests.",
             f"- No true root in input candidates: {len(absent_candidates)} cases; at least one root absent: {len(partial_candidates)} cases.", "",
             "This fixes execution/reporting correctness, not the limited candidate coverage of the "
             "latency/success-only adapter. Changing that input protocol would be a separate experiment.", "",
             "## Artifacts", "",
             "- `fold_runs/F*/dycause/`: full rankings, per-case metrics and fold summaries.",
             "- `audit.json`: independent metric recomputation, old/new comparison and source hashes.",
             "- `protocol.json`: execution settings and measured runtime.",
             "- `../rm_rs_345_paper_rqs_dycause_repaired/`: updated 12-method RQ1-RQ4 tables.",
             "- `figures/fig_rq4_rmrs_paired_effects_dycause_repaired.*` at repository root: updated figure.",
             "- The previous runs and 250-pair RQ4 figure are preserved, not overwritten."]
    (OUT / "RUN_NOTES.md").write_text("\n".join(notes) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
