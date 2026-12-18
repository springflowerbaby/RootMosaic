"""Recompute paper RQ1-RQ4 from frozen RM-RS predictions, without model execution."""
from __future__ import annotations

import csv
import math
from collections import Counter, defaultdict
from pathlib import Path
from statistics import mean, stdev

from .entities import EntityRegistry
from .evaluator import _grouped, _overall, _prediction_ranking
from .io_utils import read_json, read_jsonl, sha256_file, write_csv, write_json, write_jsonl
from .method_identity import validate_method_identity
from .metrics import paired_detection_metrics, score_ranking
from .prepare_rmrs import _canonical_entity

ROOT = Path(__file__).resolve().parents[1]
BASE = ROOT / "workspace/trainticket/datasets/k8s-v3.1-main"
DATA = BASE / "RM-RS/RecShop_M1_v1.0_345_20261001/traditional"
OLD = ROOT / "outputs/rootmosaic_eval/rm_rs_20261001"
RECENT = ROOT / "outputs/rootmosaic_eval/rm_rs_20261002_six_methods"
REPAIRED = ROOT / "outputs/rootmosaic_eval/rm_rs_remaining_repaired"
DYCAUSE = ROOT / "outputs/rootmosaic_eval/rm_rs_dycause_repaired"
OUT = ROOT / "outputs/rootmosaic_eval/rm_rs_345_paper_rqs_dycause_repaired"
METRICS = ["Hit@1", "Hit@3", "Recall@R", "FullHit@R", "NDCG@R"]
PAIRED = ["SingleDetect@3", "MultiDetect@3", "MaskingRate@3", "EnhancementRate@3", "PairedDrop@3"]
NAMES = {"baro": "BARO", "causelens": "CauseLens", "circa": "CIRCA",
         "diagfusion": "DiagFusion", "dycause": "DyCause", "e_diagnosis": "E-Diagnosis",
         "eadro": "Eadro", "lagrca": "LagRCA", "microrank": "MicroRank",
         "nezha": "Nezha", "rcd": "RCD", "tracerca": "TraceRCA"}


def read_csv(path):
    with path.open(encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def csv_out(name, rows):
    # Undefined rates must remain distinguishable from measured zero.
    write_csv(OUT / name, [{k: "N/A" if isinstance(v, float) and not math.isfinite(v) else v
                           for k, v in row.items()} for row in rows])


def canonical(value):
    return _canonical_entity(value)


def load_cases():
    folds = read_json(OLD / "fold_manifest.json")
    fold_map = {sid: str(f["fold"]) for f in folds["folds"] for sid in f["test_sample_ids"]}
    assert len(fold_map) == sum(len(f["test_sample_ids"]) for f in folds["folds"]) == 345
    prior = {c["sample_id"]: c for c in read_jsonl(RECENT / "eadro_evaluation/canonical_cases_345.jsonl")}
    cases, temporal, source_files = {}, [], []
    candidate_entities = set()
    for path in sorted(DATA.glob("*/*/metadata.json")):
        meta = read_json(path)
        gt_path = path.parent / "groundtruth.json"
        gt = read_json(gt_path)
        source_files.extend([path, gt_path])
        sid = meta["sample_id"]
        assert sid == gt["sample_id"] == path.parent.name and sid in fold_map and sid not in cases
        assert meta["ready_for_release"] and meta["delivery"]["status"] == "accepted"
        faults = meta["faults"]
        truth = sorted({canonical(f["target_component"]) for f in faults})
        assert truth == sorted(canonical(v) for v in gt["root_cause_services"])
        assert truth == sorted(prior[sid]["truth_entities"])
        assert len(truth) == gt["root_count"]
        classes = {f["fault_class"] for f in faults}
        class_relation = "none" if len(faults) == 1 else ("intra_class" if len(classes) == 1 else "cross_class")
        assert class_relation == meta["composition_type"]
        candidate_entities.update(meta["migration"]["candidate_services"])
        cases[sid] = {
            "dataset": "RM-RS", "sample_id": sid, "scenario_id": meta["migration"]["scenario_id"],
            "replicate_id": "r" + str(meta["migration"]["round"]), "fold": fold_map[sid],
            "root_entity_count": len(truth), "fault_instance_count": len(faults),
            "truth_entities": truth, "class_relation": class_relation,
            "interaction_relation": meta.get("interaction_pattern") or "not_provided",
            "request_path_relation": meta.get("path_relation") or "not_provided",
            "temporal_relation": meta.get("temporal_relation") or "not_provided",
            "metadata_path": str(path.relative_to(ROOT)), "faults": faults,
            "request_profile": meta["config"]["request_profile"],
            "observation_stages": meta["observation_stages"],
        }
        annotation_path = path.parent / "audit/annotation-draft-original.json"
        if annotation_path.exists():
            source_files.append(annotation_path)
            annotation = read_json(annotation_path)
            for relation in annotation.get("pair_relations", []):
                timing = relation.get("time") or {}
                if timing.get("label"):
                    temporal.append({"sample_id": sid, "instance_ids": "|".join(relation["instance_ids"]),
                                     "label": timing["label"], "status": timing.get("status", ""),
                                     "source": str(annotation_path.relative_to(ROOT))})
    assert cases.keys() == fold_map.keys() == prior.keys()
    for scenario in {c["scenario_id"] for c in cases.values()}:
        group = [c for c in cases.values() if c["scenario_id"] == scenario]
        assert len(group) == 5 and len({c["fold"] for c in group}) == 1
    candidate_entities.update(["host", "mysql"])
    payload = {"dataset": "RM-RS", "entities": [
        {"entity_id": c, "aliases": [c.replace("-", "_"), c + "_service", c + "_api"] +
         ({"rec-agent": ["recommendation-agent", "recommendation_agent"],
           "mysql": ["mysql_items_lock"], "host": ["node"]}.get(c, []))}
        for c in sorted(candidate_entities)]}
    return cases, EntityRegistry(payload), temporal, source_files


def source_paths(method):
    if method == "dycause":
        return [DYCAUSE / f"fold_runs/F{f}/dycause/per_case.csv" for f in range(4)]
    if method == "eadro":
        return [RECENT / "eadro_formal/predictions/eadro.jsonl"]
    if method in {"circa", "nezha", "diagfusion"}:
        name = "diagfusion_single_root_train" if method == "diagfusion" else method
        return [REPAIRED / f"fold_runs/F{f}/{name}/per_case.csv" for f in range(4)]
    if method in {"microrank", "tracerca"}:
        return [RECENT / f"trace_baseline_fix/F{f}/{method}/per_case.csv" for f in range(4)]
    if method in {"causelens", "lagrca", "e_diagnosis"}:
        suffix = "rcaeval_metric/e_diagnosis" if method == "e_diagnosis" else method
        return [RECENT / f"fold_runs/F{f}/{suffix}/per_case.csv" for f in range(4)]
    return [OLD / f"fold_runs/F{f}/{method}/per_case.csv" for f in range(4)]


def load_predictions(cases, registry):
    all_rows, audit, sources, changes = [], {}, [], []
    for method in NAMES:
        method_rows, seen = [], set()
        for fold, path in enumerate(source_paths(method)):
            sources.append(path)
            raw = read_jsonl(path) if method == "eadro" else read_csv(path)
            if method != "eadro":
                expected = {sid for sid, c in cases.items() if c["fold"] == str(fold)}
                assert len(raw) == len(expected) and {r["sample_id"] for r in raw} == expected, path
            full = {}
            if method == "diagfusion":
                full_path = path.parent / "predictions.json"
                sources.extend([full_path, path.parent / "protocol.json"])
                full = {r["sample_id"]: r for r in read_json(full_path)}
                protocol = read_json(path.parent / "protocol.json")
                assert protocol["training_protocol"] == "single-root" and not protocol["adapted_loss"]
                assert set(protocol["test_ids"]) == expected == full.keys()
                assert not set(protocol["training_ids"]) & expected
                assert all(cases[sid]["root_entity_count"] == 1 for sid in protocol["training_ids"])
            for row in raw:
                sid = row["sample_id"]
                assert sid in cases and sid not in seen, (method, sid)
                seen.add(sid)
                case = cases[sid]
                if method == "eadro":
                    provenance = validate_method_identity(method, row)
                    assert provenance["fold_manifest_sha256"] == sha256_file(OLD / "fold_manifest.json")
                    assert str(row["fold"]) == case["fold"]
                    original = _prediction_ranking(row)
                else:
                    assert sorted({canonical(v) for v in row["truth_services"].split("|")}) == case["truth_entities"]
                    original = _prediction_ranking(full[sid]) if full else row["pred_services"].split("|")
                ranking, resolved = registry.canonicalize(v for v in original if v)
                assert all(r.known for r in resolved), (method, [r.raw for r in resolved if not r.known])
                error = row.get("error", "")
                if error:
                    assert not ranking, (method, sid, "Error row unexpectedly has predictions")
                scores = score_ranking(ranking, case["truth_entities"])
                changed = {m: [float(row[m]), scores[m]] for m in scores
                           if row.get(m) not in (None, "") and not math.isclose(float(row[m]), scores[m], abs_tol=1e-10)}
                if changed:
                    # Alias correction is allowed, silent changes to otherwise identical rankings are not.
                    assert ranking != [v for v in original if v], (method, sid, changed)
                    changes.append({"method": method, "sample_id": sid, "old_ranking": "|".join(original),
                                    "new_ranking": "|".join(ranking), "metric_changes": changed})
                output = {k: v for k, v in case.items() if k not in {"faults", "request_profile", "observation_stages"}}
                output.update(method=method, truth_entities="|".join(case["truth_entities"]),
                              predicted_entities="|".join(ranking), status="error" if error else "ok", error=error,
                              ranking_length=len(ranking), source=str(path.relative_to(ROOT)), **scores)
                method_rows.append(output)
        assert seen == cases.keys(), method
        all_rows.extend(method_rows)
        audit[method] = {"n": len(method_rows), "errors": sum(bool(r["error"]) for r in method_rows),
                         "empty_rankings": sum(not r["predicted_entities"] for r in method_rows),
                         "source_metric_changes": sum(c["method"] == method for c in changes),
                         "source_files": [str(p.relative_to(ROOT)) for p in source_paths(method)]}
    return all_rows, audit, sources, changes


def fault_key(case, fault):
    return (canonical(fault["target_component"]), fault["fault_type"], fault["mechanism"], case["replicate_id"])


def select_reference(candidates, fault):
    if len(candidates) == 1:
        return candidates[0], "unique_four_key_match"
    exact = [(case, atom) for case, atom in candidates if atom["parameters"] == fault["parameters"]]
    if len(exact) == 1:
        return exact[0], "unique_exact_parameters_tiebreak"
    return None, "no_match" if not candidates else "ambiguous_reference"


def build_pairs(cases):
    singles = defaultdict(list)
    for case in cases.values():
        if case["fault_instance_count"] == 1:
            singles[fault_key(case, case["faults"][0])].append((case, case["faults"][0]))
    pairs, excluded = [], []
    for case in cases.values():
        if case["fault_instance_count"] <= 1:
            continue
        for fault in case["faults"]:
            candidates = singles[fault_key(case, fault)]
            selected, reason = select_reference(candidates, fault)
            base = {"multi_sample_id": case["sample_id"], "fault_instance_id": fault["fault_instance_id"],
                    "target_entity": canonical(fault["target_component"]), "fault_type": fault["fault_type"],
                    "injection_mechanism": fault["mechanism"], "replicate_id": case["replicate_id"],
                    "reference_candidates": "|".join(c["sample_id"] for c, _ in candidates), "selection_rule": reason}
            if selected is None:
                excluded.append(base)
                continue
            single, atom = selected
            pair = {**base, "pair_id": case["sample_id"] + ":" + fault["fault_instance_id"],
                    "single_sample_id": single["sample_id"],
                    "single_fold": single["fold"], "multi_fold": case["fold"],
                    "parameters_equal": fault["parameters"] == atom["parameters"],
                    "request_profiles_exactly_equal": single["request_profile"] == case["request_profile"],
                    "observation_durations_equal": all(
                        single["observation_stages"][stage]["window_seconds"] == case["observation_stages"][stage]["window_seconds"]
                        for stage in ("pre_fault", "during_fault")),
                    "single_parameters": atom["parameters"], "multi_parameters": fault["parameters"]}
            assert pair["target_entity"] in single["truth_entities"] and pair["target_entity"] in case["truth_entities"]
            pairs.append(pair)
    assert len({p["pair_id"] for p in pairs}) == len(pairs)
    return pairs, excluded


def paired_summary(observations):
    result = paired_detection_metrics((r["single_detect"], r["multi_detect"]) for r in observations)
    counts = Counter((r["single_detect"], r["multi_detect"]) for r in observations)
    result.update({"n" + str(s) + str(m): counts[(s, m)] for s in (0, 1) for m in (0, 1)})
    result["masking_denominator"] = result["n10"] + result["n11"]
    result["enhancement_denominator"] = result["n00"] + result["n01"]
    assert result["Q"] == sum(counts.values())
    if observations:
        assert math.isclose(result["PairedDrop@3"], (result["n10"] - result["n01"]) / result["Q"], abs_tol=1e-12)
    return result


def rq4(rows, pairs):
    lookup = {(r["method"], r["sample_id"]): r for r in rows}
    blocked = {p["pair_id"]: [m for m in NAMES if any(lookup[m, p[k]]["error"]
                for k in ("single_sample_id", "multi_sample_id"))] for p in pairs}
    excluded_errors = [{**p, "error_methods": "|".join(blocked[p["pair_id"]])}
                       for p in pairs if blocked[p["pair_id"]]]
    primary_pairs = [p for p in pairs if not blocked[p["pair_id"]]]
    summary, details, replicates = [], [], []
    for scope, selected in (("common_valid_pairs", primary_pairs), ("all_matched_error_as_miss", pairs)):
        for method in NAMES:
            observations = []
            for p in selected:
                single, multi = (lookup[method, p[k]] for k in ("single_sample_id", "multi_sample_id"))
                observations.append({"method": method, "scope": scope, **p,
                    "single_detect": int(p["target_entity"] in single["predicted_entities"].split("|")[:3]),
                    "multi_detect": int(p["target_entity"] in multi["predicted_entities"].split("|")[:3])})
            pooled = {"method": method, "scope": scope, **paired_summary(observations)}
            reps = []
            for replicate in sorted({p["replicate_id"] for p in selected}):
                rep = {"method": method, "scope": scope, "replicate_id": replicate,
                       **paired_summary([o for o in observations if o["replicate_id"] == replicate])}
                reps.append(rep)
            for metric in PAIRED:
                values = [r[metric] for r in reps if math.isfinite(r[metric])]
                pooled[metric + "_replicate_mean"] = mean(values) if values else math.nan
                pooled[metric + "_replicate_std"] = stdev(values) if len(values) > 1 else (0.0 if values else math.nan)
                pooled[metric + "_valid_replicates"] = len(values)
            summary.append(pooled)
            details.extend(observations)
            replicates.extend(reps)
    return summary, details, replicates, primary_pairs, excluded_errors


def rq3(rows, cases, temporal):
    multi = [r for r in rows if r["root_entity_count"] > 1]
    tables, folds, coverage = [], [], []
    for dim in ("class_relation", "interaction_relation", "request_path_relation", "temporal_relation"):
        labels = Counter(c[dim] for c in cases.values() if c["root_entity_count"] > 1)
        for label, count in labels.items():
            coverage.append({"dimension": dim, "label": label, "n": count,
                             "n_scenarios": len({c["scenario_id"] for c in cases.values()
                                                 if c["root_entity_count"] > 1 and c[dim] == label}),
                             "usable_formal_label": label not in ("not_provided", "not_assessed", "")})
        eligible = [r for r in multi if r[dim] not in ("not_provided", "not_assessed", "")]
        table, by_fold = _grouped(eligible, dim, dim, METRICS)
        for r in table:
            subset = [c for c in cases.values() if c["root_entity_count"] > 1 and c[dim] == r["group"]]
            r.update(n_scenarios=len({c["scenario_id"] for c in subset}),
                     n_R2=sum(c["root_entity_count"] == 2 for c in subset),
                     n_R3=sum(c["root_entity_count"] == 3 for c in subset), status="available")
        if not eligible:
            table = [{"dataset": "RM-RS", "method": m, "dimension": dim, "group": "N/A",
                      "n": 0, "folds": 0, "n_unannotated": len(multi) // len(NAMES),
                      "status": "missing_formal_annotations", **{k: math.nan for k in METRICS},
                      **{k + suffix: math.nan for k in METRICS for suffix in ("_fold_mean", "_fold_std")}}
                     for m in NAMES]
        tables.extend(table)
        folds.extend(by_fold)
    provisional = []
    memberships = defaultdict(set)
    for record in temporal:
        memberships[record["sample_id"]].add(record["label"])
    for r in multi:
        for label in sorted(memberships[r["sample_id"]]):
            provisional.append({**r, "operation_window_relation": label})
    draft, draft_folds = _grouped(provisional, "operation_window_relation", "operation_window_relation_PROVISIONAL", METRICS)
    for r in draft:
        r["status"] = "operation_return_bounds_pending_review_not_physical_effect_boundaries"
        r["groups_nonexclusive"] = True
    return tables, folds, coverage, draft, draft_folds


def paper_table(rows, group_fields):
    return [{**{k: r[k] for k in group_fields}, "n": r["n"], **{
        m: (f'{100*r[m + "_fold_mean"]:.2f} +/- {100*r[m + "_fold_std"]:.2f}'
            if math.isfinite(r[m + "_fold_mean"]) else "N/A") for m in METRICS}} for r in rows]


def across_methods(table, by_fold):
    output = []
    for dimension, group in sorted({(r["dimension"], r["group"]) for r in table}):
        selected = [r for r in table if r["dimension"] == dimension and r["group"] == group]
        assert len(selected) == len(NAMES)
        result = {"dimension": dimension, "group": group, "n_methods": len(selected),
                  "n_samples": selected[0]["n"], "weighting": "equal methods within each fold, then equal folds"}
        for metric in METRICS:
            finite = [r[metric] for r in selected if math.isfinite(r[metric])]
            result[metric + "_pooled_method_mean"] = mean(finite) if finite else math.nan
            fold_values = []
            for fold in sorted({r["fold"] for r in by_fold}):
                values = [r[metric] for r in by_fold if r["dimension"] == dimension and r["group"] == group and r["fold"] == fold]
                if values:
                    assert len(values) == len(NAMES)
                    fold_values.append(mean(values))
            result[metric + "_fold_mean"] = mean(fold_values) if fold_values else math.nan
            result[metric + "_fold_std"] = stdev(fold_values) if len(fold_values) > 1 else (0.0 if fold_values else math.nan)
        output.append(result)
    return output


def main():
    cases, registry, temporal, sources = load_cases()
    rows, methods, prediction_sources, changes = load_predictions(cases, registry)
    sources += prediction_sources + [OLD / "fold_manifest.json", Path(__file__), DYCAUSE / "protocol.json",
                                    DYCAUSE / "audit.json",
                                    ROOT / "rootmosaic_eval/metrics.py", ROOT / "rootmosaic_eval/evaluator.py"]
    pairs, ambiguous = build_pairs(cases)
    summaries, details, reps, primary_pairs, error_pairs = rq4(rows, pairs)
    overall, folds = _overall(rows, METRICS)
    rq2_table, rq2_folds = _grouped(rows, "root_entity_count", "root_entity_count", METRICS)
    rq3_table, rq3_folds, coverage, draft, draft_folds = rq3(rows, cases, temporal)
    for name, data in {
        "per_case.csv": rows, "rq1_overall.csv": overall, "rq1_by_fold.csv": folds,
        "rq2_by_root_entity_count.csv": rq2_table, "rq2_by_fold.csv": rq2_folds,
        "rq3_by_relation.csv": rq3_table, "rq3_by_fold.csv": rq3_folds,
        "rq3_annotation_coverage.csv": coverage, "rq3_temporal_PROVISIONAL.csv": draft,
        "rq3_across_methods.csv": across_methods(rq3_table, rq3_folds),
        "rq3_temporal_PROVISIONAL_by_fold.csv": draft_folds, "rq3_temporal_source_records.csv": temporal,
        "rq4_paired_summary.csv": summaries, "rq4_paired_observations.csv": details,
        "rq4_by_replicate.csv": reps, "rq4_excluded_ambiguous.csv": ambiguous,
        "rq4_paper_percent.csv": [{"method": r["method"], "scope": r["scope"], "Q": r["Q"],
                                  "masking_denominator": r["masking_denominator"],
                                  "enhancement_denominator": r["enhancement_denominator"],
                                  **{m: f"{100*r[m]:.2f}" if math.isfinite(r[m]) else "N/A" for m in PAIRED}}
                                 for r in summaries],
        "rq4_excluded_execution_errors.csv": error_pairs,
        "rq1_paper_percent.csv": paper_table([r for r in overall if r["scope"] == "all"], ["method"]),
        "rq2_paper_percent.csv": paper_table(rq2_table, ["method", "group"]),
        "rq3_paper_percent.csv": paper_table(rq3_table, ["method", "dimension", "group"]),
    }.items():
        csv_out(name, data)
    write_jsonl(OUT / "canonical_cases.jsonl", cases.values())
    write_json(OUT / "entity_registry.json", registry.payload)
    write_jsonl(OUT / "rq4_pair_manifest.jsonl", pairs)
    write_jsonl(OUT / "rq4_primary_pair_manifest.jsonl", primary_pairs)
    write_jsonl(OUT / "metric_alias_corrections.jsonl", changes)
    provenance = [{"path": str(p.relative_to(ROOT)), "sha256": sha256_file(p)} for p in sorted(set(sources))]
    write_json(OUT / "source_manifest.json", provenance)
    audit = {"dataset": "RM-RS-345", "methods": methods, "sample_count": len(cases),
             "scenario_count": len({c["scenario_id"] for c in cases.values()}),
             "root_count_distribution": dict(Counter(c["root_entity_count"] for c in cases.values())),
             "all_4140_predictions_rescored": len(rows) == 12 * 345,
             "paper_rq123_aggregation": "four-fold mean and sample standard deviation; pooled also supplied",
             "rq4": {"eligible_multi_fault_targets": len(pairs) + len(ambiguous),
                     "matched_pairs": len(pairs), "ambiguous_or_missing": len(ambiguous),
                     "common_valid_pairs": len(primary_pairs), "excluded_execution_error_pairs": len(error_pairs),
                     "parameter_equal_primary_pairs": sum(p["parameters_equal"] for p in primary_pairs),
                     "exact_profile_equal_primary_pairs": sum(p["request_profiles_exactly_equal"] for p in primary_pairs),
                     "window_duration_equal_primary_pairs": sum(p["observation_durations_equal"] for p in primary_pairs),
                     "cross_fold_primary_pairs": sum(p["single_fold"] != p["multi_fold"] for p in primary_pairs),
                     "interpretation": "matched localization outcomes only; not controlled fault interactions"},
             "rq3_formal_relation_analysis_complete": all(c["usable_formal_label"] for c in coverage)}
    write_json(OUT / "audit.json", audit)
    lines = ["# RM-RS 345: Paper RQ1-RQ4", "",
             "12 methods, 345 samples, 69 scenarios, frozen scenario-grouped four folds. No models rerun.", "",
             "## Protocol", "",
             "- RQ1: all 345 samples; RQ2: distinct canonical root entities R=1/2/3.",
             "- RQ1-RQ3: unweighted fold mean and sample standard deviation (ddof=1). CSVs also retain pooled means. `*_paper_percent.csv` uses percentages.",
             "- RQ3: multi-entity cases, available category labels only. Missing interaction, request-path and temporal labels are N/A, not inferred from old topology or copied from the old 255-case set.",
             "- RQ3 temporal PROVISIONAL files reuse original draft operation-window annotations, not verified physical fault intervals; groups are nonexclusive for triple-fault cases. These are supplementary, not formal temporal conclusions.",
             "- All rankings are canonicalized and rescored, including recommendation-agent -> rec-agent. Alias-related differences from stored scores are recorded in metric_alias_corrections.jsonl.",
             "- RQ4 matches fault instances by entity, fault type, actual injection mechanism, and replicate. Uses the per-fault record, never zip(sorted root entities, fault types). Unique exact parameter equality breaks reference ties; unresolved ties are excluded without consulting predictions.",
             "- RQ4 primary: common valid pairs with no execution errors for any of the 12 methods. Non-error empty rankings remain valid misses. All matched pairs with execution errors counted as misses are supplied separately as sensitivity analysis.",
             "- RQ4: pooled paired counts are primary; replicate mean/std is additional, not four-fold variance. Paired observations may join out-of-fold predictions from different trained folds.",
             "- Masking = n10/(n10+n11); Enhancement = n01/(n00+n01); zero denominator = N/A; PairedDrop = (n10-n01)/Q. Conditional rates are not additive.",
             "- Matching the four keys does not guarantee equal fault strength, workload or physical fault duration. Parameter/profile equality flags are supplied; these comparisons describe outcome changes, not causal interaction mechanisms.", "",
             "## Method Qualifications", "",
             "- DiagFusion: original TAGClassifier, single-root-only training and original categorical loss, RM-RS input adaptation; not the RM-TT statistical adapter.",
             "- Eadro: validated official patched network, single-root-only training. Source identity and frozen-fold hashes verified.",
             "- CIRCA: repaired core-metric configuration, not full-metric CIRCA. Nezha: repaired input pipeline; see ../rm_rs_remaining_repaired/RUN_NOTES.md.",
             "- DyCause: all 345 cases rerun with one worker and one numerical thread. Internal truth-index evaluation is disabled; the benchmark evaluator scores full entity truth. Input selection, frontend selection and ranking parameters are unchanged. See ../rm_rs_dycause_repaired/audit.json.",
             "- The DyCause latency/success-only input can omit true root entities. Legitimate empty rankings remain misses; this repair does not extend candidate coverage or invent fallback rankings.",
             "- Previous tables and the 250-pair figure remain in rm_rs_345_paper_rqs and figures/fig_rq4_rmrs_paired_effects.* for audit. This directory supersedes them after the DyCause rerun.", "",
             "## Coverage", "", f"RQ4 eligible targets: {len(pairs)+len(ambiguous)}; unambiguous matches: {len(pairs)}; common valid: {len(primary_pairs)}.", "",
             f"Matching coverage: {len(pairs)/(len(pairs)+len(ambiguous)):.2%}; primary coverage: {len(primary_pairs)/(len(pairs)+len(ambiguous)):.2%}. "
             f"Excluded {len(ambiguous)} ambiguous references and {len(error_pairs)} pairs involving execution errors. "
             f"Of primary pairs, {sum(p['parameters_equal'] for p in primary_pairs)} have exactly equal parameter dictionaries and "
             f"{sum(p['request_profiles_exactly_equal'] for p in primary_pairs)} have exactly equal request-profile dictionaries. "
             "Nonidentical dictionaries are not themselves proof of unequal realized load, but equality of workload has not been established for the other pairs.", "",
             "| Method | Samples | Execution errors | Empty rankings |",
             "|---|---:|---:|---:|"]
    lines += [f"| {NAMES[m]} | {a['n']} | {a['errors']} | {a['empty_rankings']} |" for m, a in methods.items()]
    lines += ["", "## RQ1: Four-Fold Mean +/- SD (%)", "",
              "| Method | Hit@1 | Hit@3 | Recall@R | FullHit@R | NDCG@R |", "|---|---:|---:|---:|---:|---:|"]
    for r in paper_table([r for r in overall if r["scope"] == "all"], ["method"]):
        lines.append("| " + " | ".join([NAMES[r["method"]]] + [r[m] for m in METRICS]) + " |")
    lines += ["", "## Files", "",
              "- `rq1_paper_percent.csv`, `rq2_paper_percent.csv`, `rq3_paper_percent.csv`: per-method paper tables, percent mean +/- SD.",
              "- `rq3_across_methods.csv`: equal-weight 12-method averages; missing relation groups remain N/A.",
              "- `rq4_paper_percent.csv`: paired rates in percent; PairedDrop is percentage points. Both common-valid primary and all-matched sensitivity are retained.",
              "- `rq4_paired_observations.csv`, pair manifests, exclusions: every matched transition and denominator can be reproduced.",
              "- `audit.json`, `source_manifest.json`, `metric_alias_corrections.jsonl`: coverage, SHA-256 provenance and explicit rescoring changes.",
              "- Figure: `figures/fig_rq4_rmrs_paired_effects_dycause_repaired.pdf` (also PNG/SVG), relative to repository root. No order-by footer.", "",
              "## Reproduce", "", "```powershell", "python -m rootmosaic_eval.report_rmrs_345",
              "python figures/gen_fig_rq4_rmrs.py", "python -m unittest discover -s tests -p test_rmrs_paper_rqs.py", "```"]
    (OUT / "README.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print({"output": str(OUT), "methods": methods, "rq4": audit["rq4"]})


if __name__ == "__main__":
    main()
