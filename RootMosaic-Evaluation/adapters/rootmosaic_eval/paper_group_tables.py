"""Recompute manuscript Tables 5-7 as group-level, equal-method averages."""
import csv
import math
from collections import Counter, defaultdict
from pathlib import Path
from statistics import mean, stdev

from .io_utils import sha256_file, write_csv, write_json
from .metrics import score_ranking
from .report_rmrs_345 import NAMES

ROOT = Path(__file__).resolve().parents[1]
BASE = ROOT / "workspace/trainticket/datasets/k8s-v3.1-main"
RS = ROOT / "outputs/rootmosaic_eval/rm_rs_345_paper_rqs_dycause_repaired"
TT = ROOT / "outputs/rootmosaic_eval/rm_tt/evaluation_rq4_comparable"
EADRO = ROOT / "outputs/eadro_rmtt_rerun_20260929/evaluation"
LABELS = BASE / "_manifests/canonical-label-v1.0.csv"
PDF = ROOT / "paper.pdf"
OUT = ROOT / "outputs/rootmosaic_eval/paper_tables_5_7_recomputed"
METRICS = ["Hit@1", "Recall@R", "NDCG@R", "FullHit@R"]
RQ3_METRICS = METRICS[1:]
TT_GROUPS = [
    ("composition_type", "partial_overlap"), ("composition_type", "staggered"),
    *[("interaction_pattern", g) for g in [
        "config_plus_dependency", "contacts_downstream", "contacts_service_db_downstream",
        "cross_dependency_contacts", "cross_path_business_business", "same_path_business_business",
        "same_path_triple_business", "service_db_business", "service_plus_own_db", "trigger_amplifier_chain"]],
    ("path_relation", "disjoint_paths"),
]
RS_GROUPS = [
    *[("composition_type", g) for g in ("nested", "partial_overlap", "simultaneous", "staggered")],
    *[("fault_category", g) for g in ("cross_class", "intra_class", "mixed_class")],
    *[("interaction_pattern", g) for g in ("fault_masking", "independent_parallel", "trigger_amplifier")],
    *[("path_relation", g) for g in ("ancestor_descendant", "disjoint_paths", "same_component")],
]


def read_csv(path):
    with path.open(encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def load_rows():
    rows = [r for r in read_csv(TT / "per_case.csv") if r["method"] != "eadro"]
    rows += read_csv(EADRO / "per_case.csv")
    rows += read_csv(RS / "per_case.csv")
    labels = {r["sample_id"]: r for r in read_csv(LABELS) if r["dataset"] == "RM-TT"}
    for row in rows:
        row["root_entity_count"] = int(row["root_entity_count"])
        computed = score_ranking(row["predicted_entities"].split("|"), row["truth_entities"].split("|"))
        for metric in METRICS:
            assert math.isclose(computed[metric], float(row[metric]), abs_tol=1e-12), (row["sample_id"], metric)
            row[metric] = computed[metric]
        if row["dataset"] == "RM-TT":
            label = labels[row["sample_id"]]
            assert set(label["root_services"].split("|")) == set(row["truth_entities"].split("|"))
            assert int(label["root_service_count"]) == row["root_entity_count"]
            row["paper_composition"] = label["raw_composition_type"]
            row["paper_interaction"] = label["scenario_family"]
            row["paper_path"] = label["raw_path_relation"]
        else:
            # New delivery uses composition_type for category, not temporal relations.
            row["paper_composition"] = row["temporal_relation"]
            row["paper_interaction"] = row["interaction_relation"]
            row["paper_path"] = row["request_path_relation"]
    for dataset, n in (("RM-TT", 250), ("RM-RS", 345)):
        subset = [r for r in rows if r["dataset"] == dataset]
        assert Counter(r["method"] for r in subset) == {m: n for m in NAMES}
        reference = {r["sample_id"] for r in subset if r["method"] == "baro"}
        for method in NAMES:
            current = [r for r in subset if r["method"] == method]
            assert len(current) == len({r["sample_id"] for r in current})
            assert {r["sample_id"] for r in current} == reference
        by_sample = defaultdict(list)
        for r in subset:
            by_sample[r["sample_id"]].append(r)
        for values in by_sample.values():
            assert len({(r["fold"], r["root_entity_count"], r["truth_entities"]) for r in values}) == 1
    return rows


def summarize_group(rows):
    if not rows:
        return {"n_samples": 0, "n_scenarios": 0, "n_methods": 12, "n_folds": 0,
                **{m + suffix: None for m in METRICS for suffix in ("", "_fold_std", "_pooled")}}, []
    assert {r["method"] for r in rows} == set(NAMES)
    sample_ids = {r["sample_id"] for r in rows}
    assert len(rows) == len(sample_ids) * 12
    reference = None
    for method in NAMES:
        selected = [r for r in rows if r["method"] == method]
        assert Counter(r["sample_id"] for r in selected) == {sid: 1 for sid in sample_ids}
        assignments = {(r["sample_id"], r["fold"]) for r in selected}
        if reference is None:
            reference = assignments
        assert assignments == reference
    fold_summaries = []
    for fold in sorted({r["fold"] for r in rows}):
        selected = [r for r in rows if r["fold"] == fold]
        summary = {"fold": fold, "n_samples": len({r["sample_id"] for r in selected}), "n_methods": 12}
        for m in METRICS:
            method_means = [mean(r[m] for r in selected if r["method"] == method) for method in NAMES]
            summary[m] = mean(method_means)
        fold_summaries.append(summary)
    summary = {"n_samples": len(sample_ids), "n_scenarios": len({r["scenario_id"] for r in rows}),
               "n_methods": 12, "n_folds": len(fold_summaries),
               "n_R1": len({r["sample_id"] for r in rows if r["root_entity_count"] == 1}),
               "n_R2": len({r["sample_id"] for r in rows if r["root_entity_count"] == 2}),
               "n_R3": len({r["sample_id"] for r in rows if r["root_entity_count"] == 3})}
    for m in METRICS:
        values = [r[m] for r in fold_summaries]
        summary[m] = mean(values)
        summary[m + "_fold_std"] = stdev(values) if len(values) > 1 else None
        summary[m + "_pooled"] = mean(mean(r[m] for r in rows if r["method"] == method) for method in NAMES)
    return summary, fold_summaries


def fmt(value):
    return "N/A" if value is None else f"{value:.4f}"


def table_markdown(rows):
    fields = list(rows[0])
    return "\n".join(["| " + " | ".join(fields) + " |", "| " + " | ".join(["---"] * len(fields)) + " |"] +
                     ["| " + " | ".join(str(r[k]) for k in fields) + " |" for r in rows])


def main():
    rows = load_rows()
    details, fold_details, memberships = [], [], []

    def add(table, dataset, dimension, group, selected, status):
        identity = {"table": table, "dataset": dataset, "dimension": dimension, "group": group, "status": status}
        summary, folds = summarize_group(selected)
        details.append({**identity, **summary})
        fold_details.extend({**identity, **f} for f in folds)
        unique = {r["sample_id"]: r for r in selected}
        memberships.extend({**identity, "sample_id": sid, "scenario_id": r["scenario_id"], "fold": r["fold"]}
                           for sid, r in unique.items())
        return summary

    table5 = []
    for dataset in ("RM-TT", "RM-RS"):
        for root_count in (1, 2, 3):
            selected = [r for r in rows if r["dataset"] == dataset and r["root_entity_count"] == root_count]
            result = add("5", dataset, "root_entity_count", str(root_count), selected, "available")
            if root_count == 1:
                assert all(math.isclose(result[m], result["Hit@1"], abs_tol=1e-12) for m in METRICS)
            table5.append({"Dataset": dataset, "Root Count": root_count, **{m: fmt(result[m]) for m in METRICS}})

    tables = {}
    for table, dataset, groups in (("6", "RM-TT", TT_GROUPS), ("7", "RM-RS", RS_GROUPS)):
        output = []
        for dimension, group in groups:
            field = {"composition_type": "paper_composition", "fault_category": "class_relation",
                     "interaction_pattern": "paper_interaction", "path_relation": "paper_path"}[dimension]
            selected = [r for r in rows if r["dataset"] == dataset and r["root_entity_count"] > 1 and r[field] == group]
            status = "available" if selected else "missing_formal_annotation"
            if table == "6" and dimension == "interaction_pattern":
                status = "scenario_family_not_verified_interaction_mechanism"
            if table == "7" and group == "mixed_class":
                status = "no_group_in_current_category_taxonomy"
            result = add(table, dataset, dimension, group, selected, status)
            output.append({"Dimension": dimension, "Group": group, **{m: fmt(result[m]) for m in RQ3_METRICS}})
        tables[table] = output

    # Keep a semantically normalized alternative rather than silently renaming
    # the legacy scenario-family or inferred-path rows in the submitted table.
    canonical_tt = []
    for dimension in ("class_relation", "temporal_relation", "interaction_relation", "request_path_relation"):
        multi = [r for r in rows if r["dataset"] == "RM-TT" and r["root_entity_count"] > 1]
        for group in sorted({r[dimension] for r in multi}):
            result = add("6_canonical_alternative", "RM-TT", dimension, group,
                         [r for r in multi if r[dimension] == group], "existing_canonical_labels")
            canonical_tt.append({"Dimension": dimension, "Group": group, **{m: fmt(result[m]) for m in RQ3_METRICS}})

    write_csv(OUT / "table5_rq2.csv", table5)
    write_csv(OUT / "table6_rq3_rmtt.csv", tables["6"])
    write_csv(OUT / "table7_rq3_rmrs.csv", tables["7"])
    write_csv(OUT / "table6_canonical_alternative.csv", canonical_tt)
    write_csv(OUT / "group_statistics.csv", [{k: "N/A" if v is None else v for k, v in r.items()} for r in details])
    write_csv(OUT / "by_fold.csv", fold_details)
    write_csv(OUT / "group_membership.csv", memberships)
    sources = [PDF, TT / "per_case.csv", EADRO / "per_case.csv", RS / "per_case.csv", LABELS, Path(__file__)]
    write_json(OUT / "audit.json", {
        "source_pdf_pages": [13, 16, 17], "methods": list(NAMES), "method_weighting": "equal weight, 1/12",
        "aggregation": "within group and fold: sample mean per method, then mean of 12 methods; mean of nonempty folds",
        "standard_deviation": "sample SD across occupied folds; N/A for fewer than two folds; not across methods",
        "ranking_scores_independently_recomputed": len(rows), "r1_metric_identity_passed": True,
        "scope": "RQ2 all cases stratified by entity count; RQ3 distinct root entity count > 1",
        "missing_rq3_rows": [r for r in details if r["table"] in ("6", "7") and r["n_samples"] == 0],
        "source_manifest": [{"path": str(p), "sha256": sha256_file(p)} for p in sources],
    })
    notes = ["# Recomputed manuscript Tables 5-7", "",
             "Source layout: RootMosaic (2).pdf, pp. 16-17; aggregation follows Section 4.4, p. 13.",
             "These are group-level summaries over all 12 methods, not method-by-group tables.", "",
             "## Aggregation", "",
             "For each group and held-out fold, compute the sample mean separately for each method, "
             "then average the 12 methods with equal weights. Average these fold means for the table value. "
             "An empty fold contributes no estimate, not a zero. `group_statistics.csv` supplies occupied "
             "fold counts, sample counts, sample SD across folds, and pooled alternatives. Small groups "
             "represented in only one fold have no estimable fold SD. Paper CSVs match the existing "
             "column order and four-decimal, 0-1 scale; no Method column is included.", "",
             "RQ2 includes all cases (RM-TT 250, RM-RS 345); RQ3 uses R>1 (160 and 195 cases). "
             "RM-TT uses corrected Eadro results; RM-RS uses the completed single-label DiagFusion "
             "network and repaired DyCause. All 7,140 per-case metric rows were checked from rankings.", "",
             "## Table 5", "", table_markdown(table5), "",
             "For R=1, Hit@1 = Recall@R = NDCG@R = FullHit@R exactly before rounding. "
             "The PDF's RM-RS R=1 row violates this identity (0.2398 versus 0.3468), so it must not be retained.", "",
             "## Table 6: Existing Row Structure", "", table_markdown(tables["6"]), "",
             "The interaction_pattern rows in the PDF are scenario-family names. These group memberships "
             "are preserved for reproduction, but their heading should be scenario_family if reporting "
             "them as such; they do not establish fault interaction mechanisms. The raw RM-TT path "
             "field is empty, so the old disjoint_paths row is not reproducible from validated raw "
             "memberships and is N/A. Do not silently substitute the differently defined canonical "
             "different_request_path group. `table6_canonical_alternative.csv` supplies a separate "
             "table based on the existing canonical category/time/interaction/path labels.", "",
             "## Table 7: Existing Row Structure", "", table_markdown(tables["7"]), "",
             "The new 345-case RM-RS release provides cross_class/intra_class memberships, not the "
             "old 255-case temporal, interaction or path annotations. mixed_class is absent from the "
             "current intra/cross taxonomy. Unavailable groups are N/A, not zero and not copied from "
             "the old dataset. Draft operation-window annotations are not substituted for formal "
             "temporal labels. Only the two supported category rows can currently be populated.", "",
             "## Reproduce", "", "`python -m rootmosaic_eval.paper_group_tables`", "",
             "No models were trained and the source PDF was not edited. Keep the CSVs and audit "
             "together; missing group annotations require label review, not additional model runs."]
    (OUT / "README.md").write_text("\n".join(notes) + "\n", encoding="utf-8")
    print(table_markdown(table5))
    print("\nSaved: " + str(OUT))


if __name__ == "__main__":
    main()
