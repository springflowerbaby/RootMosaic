"""Evidence-indexed RQ3 annotations and reaggregation; no model execution."""
import hashlib
import itertools
import json
import math
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path
from statistics import mean
from urllib.parse import urlparse

from .io_utils import read_json, read_jsonl, sha256_file, write_csv, write_json, write_jsonl
from .paper_group_tables import LABELS, METRICS, NAMES, ROOT, RS, RS_GROUPS, fmt, read_csv, summarize_group, table_markdown
from .prepare_rmrs import _canonical_entity
from .metrics import score_ranking

OUT = ROOT / "outputs/rootmosaic_eval/rm_rs_345_rq3_annotated"
VERSION = "rmrs-rq3-evidence-v1"
MISSING = {None, "", "not_provided", "not_assessed", "unknown"}


def entity(value):
    value = str(value or "").replace("_", "-").lower()
    for suffix in ("-service", "-api"):
        if value.endswith(suffix):
            value = value[:-len(suffix)]
    return _canonical_entity(value)


def timestamp(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()


def interval_relation(a, b, tolerance=0):
    """Half-open recorded intervals; simultaneity means matching BOTH endpoints."""
    if any(x is None for x in (*a, *b)) or a[1] <= a[0] or b[1] <= b[0]:
        return "unknown"
    if abs(a[0] - b[0]) <= tolerance and abs(a[1] - b[1]) <= tolerance:
        return "simultaneous"
    if (a[0] <= b[0] and b[1] <= a[1]) or (b[0] <= a[0] and a[1] <= b[1]):
        return "nested"
    return "partial_overlap" if max(a[0], b[0]) < min(a[1], b[1]) else "staggered"


def tags_dict(tags):
    return tags if isinstance(tags, dict) else {x["key"]: x.get("value") for x in (tags or [])}


def span_entities(span):
    values = {entity(span.get("service"))}
    tags = tags_dict(span.get("tags"))
    # A recorded HTTP response witnesses the destination even without its own
    # instrumented span. Do not infer an executed hop from a failed connection.
    if tags.get("span.kind") == "client" and tags.get("http.status_code") is not None:
        host = urlparse(tags.get("http.url", "")).hostname
        if host and not host.replace(".", "").isdigit():
            values.add(entity(host.split(".")[0]))
    if tags.get("db.system") == "mysql":
        values.add("mysql")
    return values - {""}


def trace_witnesses(spans, roots):
    """Positive chain evidence only; never connect service-level edges across traces."""
    nodes = {s["span_id"]: s for s in spans}
    witnesses = {}
    for span in spans:
        chain, seen, entities = [], set(), set()
        current = span
        while current and current["span_id"] not in seen:
            sid = current["span_id"]
            seen.add(sid)
            chain.append(sid)
            entities.update(span_entities(current))
            current = nodes.get(current.get("parent_span_id"))
        present = sorted(entities & set(roots))
        if len(present) >= 2:
            key = tuple(present)
            witnesses.setdefault(key, {"entities": present, "span_ids_leaf_to_root": chain})
    return list(witnesses.values())


def scan_paths(path, roots):
    traces = defaultdict(list)
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for line in handle:
            digest.update(line)
            if line.strip():
                span = json.loads(line)
                traces[span["trace_id"]].append(span)
    evidence = {}
    seen_roots = set()
    for trace_id, spans in traces.items():
        for span in spans:
            seen_roots.update(span_entities(span) & set(roots))
        for witness in trace_witnesses(spans, roots):
            key = tuple(witness["entities"])
            evidence.setdefault(key, {**witness, "trace_id": trace_id, "source": str(path.relative_to(ROOT))})
    return list(evidence.values()), sorted(seen_roots), digest.hexdigest(), len(traces)


def annotate():
    cases = read_jsonl(RS / "canonical_cases.jsonl")
    old = defaultdict(list)
    for row in read_csv(LABELS):
        if row["dataset"] == "RM-RS":
            old[row["scenario_id"]].append(row)
    labels, pairs, paths, legacy, sources = [], [], [], [], {}
    for index, case in enumerate(cases):
        sid = case["sample_id"]
        source = ROOT / case["metadata_path"]
        meta = read_json(source)
        sources[str(source.relative_to(ROOT))] = sha256_file(source)
        faults = meta["faults"]
        roots = sorted({entity(f["target_component"]) for f in faults})
        assert roots == sorted(case["truth_entities"])
        assert len(roots) == case["root_entity_count"]
        identity = {k: case[k] for k in ("dataset", "sample_id", "scenario_id", "replicate_id", "fold", "root_entity_count")}
        label = {**identity, "label_version": VERSION, "truth_entities": "|".join(roots),
                 "fault_category": "not_applicable", "operation_window_relations": "not_applicable",
                 "planned_window_relations": "not_applicable", "request_path_relation": "not_applicable",
                 "path_status": "not_applicable", "observed_subset_chain": False,
                 "interaction_pattern": "not_applicable", "interaction_status": "not_applicable",
                 "metadata_source": case["metadata_path"]}
        if len(roots) == 1:
            labels.append(label)
            continue
        label["fault_category"] = "intra_class" if len({f["fault_class"] for f in faults}) == 1 else "cross_class"
        label["interaction_pattern"] = "unknown"
        label["interaction_status"] = "no_verified_comparative_annotation_in_release"
        assert meta.get("interaction_pattern") in MISSING, "Inspect newly supplied interaction annotation"
        draft_path = source.parent / "audit/annotation-draft-original.json"
        draft = read_json(draft_path)
        sources[str(draft_path.relative_to(ROOT))] = sha256_file(draft_path)
        draft_pairs = {frozenset(p["instance_ids"]): p for p in draft.get("pair_relations", [])}
        op_labels, planned_labels = set(), set()
        for a, b in itertools.combinations(faults, 2):
            ids = [a["fault_instance_id"], b["fault_instance_id"]]
            wa = tuple(timestamp(a[k]) if a.get(k) else None for k in ("injected_at", "recovered_at"))
            wb = tuple(timestamp(b[k]) if b.get(k) else None for k in ("injected_at", "recovered_at"))
            pa, pb = a.get("planned_window", {}), b.get("planned_window", {})
            planned = interval_relation((pa.get("start"), pa.get("end")), (pb.get("start"), pb.get("end")))
            if pa.get("clock_id") != pb.get("clock_id") or pa.get("time_basis") != pb.get("time_basis"):
                planned = "unknown"
            relation = interval_relation(wa, wb)
            op_labels.add(relation)
            planned_labels.add(planned)
            draft_pair = draft_pairs.get(frozenset(ids), {})
            assert (draft_pair.get("interaction") or {}).get("label") in MISSING
            record = {**identity, "pair": "|".join(ids), "relation": relation,
                      "a_start": wa[0], "a_end": wa[1], "b_start": wb[0], "b_end": wb[1],
                      "planned_relation": planned, "draft_relation": (draft_pair.get("time") or {}).get("label"),
                      "timing_basis": "successful_operation_return_bounds_not_physical_effects",
                      "source": case["metadata_path"], "draft_source": str(draft_path.relative_to(ROOT))}
            for tol in (0, 1, 2):
                record[f"relation_tolerance_{tol}s"] = interval_relation(wa, wb, tol)
                record[f"onset_tolerance_{tol}s"] = "unknown" if wa[0] is None or wb[0] is None else (
                    "simultaneous" if abs(wa[0] - wb[0]) <= tol else "staggered")
            pairs.append(record)
        label["operation_window_relations"] = "|".join(sorted(op_labels))
        label["planned_window_relations"] = "|".join(sorted(planned_labels))
        label["request_path_relation"] = "unknown"
        label["path_status"] = "partial_capture_no_positive_all_root_chain"
        trace_path = source.parent / "raw/traces_calltree/during_fault_traces.jsonl"
        if trace_path.exists():
            witnesses, observed, digest, trace_count = scan_paths(trace_path, roots)
            sources[str(trace_path.relative_to(ROOT))] = digest
            label["path_observed_roots"] = "|".join(observed)
            label["path_trace_count"] = trace_count
            for witness in witnesses:
                paths.append({**identity, **witness, "stage": "during_fault"})
            if any(set(w["entities"]) == set(roots) for w in witnesses):
                label["request_path_relation"] = "same_request_path"
                label["path_status"] = "positive_chain_witness_during_fault_phase"
            elif witnesses:
                # A subset witness does not rule out an unobserved all-root chain.
                label["observed_subset_chain"] = True
                label["path_status"] = "subset_chain_witness_exclusive_relation_unresolved"
        prior = old[case["scenario_id"]]
        old_roots = {tuple(sorted({entity(v) for v in r["root_services"].split("|")})) for r in prior}
        legacy.append({**identity, "new_roots": "|".join(roots),
                       "old_roots": ";".join("|".join(r) for r in sorted(old_roots)),
                       "old_temporal": "|".join(sorted({r["raw_composition_type"] for r in prior})),
                       "old_interaction": "|".join(sorted({r["raw_interaction_pattern"] for r in prior})),
                       "old_path": "|".join(sorted({r["raw_path_relation"] for r in prior})),
                       "mapping_status": "no_old_scenario" if not prior else (
                           "entity_set_changed" if tuple(roots) not in old_roots else "entity_set_matches_only_not_relation_validation"),
                       "action": "retain_provenance_do_not_promote_old_relation"})
        labels.append(label)
        if (index + 1) % 25 == 0:
            print(f"Inspected {index + 1}/{len(cases)} samples", flush=True)
    sources[str(LABELS.relative_to(ROOT))] = sha256_file(LABELS)
    sources[str((RS / "canonical_cases.jsonl").relative_to(ROOT))] = sha256_file(RS / "canonical_cases.jsonl")
    return labels, pairs, paths, legacy, sources


def aggregate(labels):
    rows = read_csv(RS / "per_case.csv")
    for row in rows:
        row["root_entity_count"] = int(row["root_entity_count"])
        recomputed = score_ranking(row["predicted_entities"].split("|"), row["truth_entities"].split("|"))
        for m in METRICS:
            assert math.isclose(float(row[m]), recomputed[m], abs_tol=1e-12)
            row[m] = float(row[m])
    assert len(rows) == 345 * 12
    label_map = {r["sample_id"]: r for r in labels}
    assert len(label_map) == 345
    for row in rows:
        label = label_map[row["sample_id"]]
        assert row["truth_entities"] == label["truth_entities"] and row["fold"] == label["fold"]
    groups = [
        ("fault_category", "fault_category", ("cross_class", "intra_class")),
        ("operation_window_relation", "operation_window_relations", ("simultaneous", "nested", "partial_overlap", "staggered", "unknown")),
        ("request_path_relation", "request_path_relation", ("same_request_path", "partially_shared_path", "different_request_path", "unknown")),
        ("interaction_pattern", "interaction_pattern", ("trigger_amplifier", "fault_masking", "independent_parallel", "unknown")),
        ("planned_window_relation_SUPPLEMENT", "planned_window_relations", ("simultaneous", "nested", "partial_overlap", "staggered", "unknown")),
    ]
    paper, stats, folds, memberships, by_method = [], [], [], [], []
    for dimension, field, values in groups:
        for group in values:
            ids = {r["sample_id"] for r in labels if r["root_entity_count"] > 1 and group in r[field].split("|")}
            subset = [r for r in rows if r["sample_id"] in ids]
            summary, fs = summarize_group(subset)
            identity = {"Dimension": dimension, "Group": group}
            status = "unresolved_coverage_only" if group == "unknown" else ("available" if ids else "no_supported_members")
            stats.append({**identity, "status": status, **summary})
            folds.extend({**identity, **f} for f in fs)
            memberships.extend({**identity, "sample_id": sid} for sid in sorted(ids))
            paper.append({**identity, "Samples": len(ids), "Scenarios": summary["n_scenarios"],
                          **{m: fmt(summary[m]) for m in METRICS[1:]}, "Status": status})
            for method in NAMES:
                selected = [r for r in subset if r["method"] == method]
                occupied = sorted({r["fold"] for r in selected})
                by_method.append({**identity, "method": method, "n_samples": len(selected),
                                  **{m: mean(mean(r[m] for r in selected if r["fold"] == f) for f in occupied)
                                     if occupied else "N/A" for m in METRICS}})
    write_csv(OUT / "rq3_all_groups.csv", paper)
    write_csv(OUT / "rq3_paper_supported.csv", [r for r in paper if r["Status"] == "available" and "SUPPLEMENT" not in r["Dimension"]])
    write_csv(OUT / "table7_rq3_rmrs.csv", [
        {k: r[k] for k in ("Dimension", "Group", *METRICS[1:])}
        for r in paper if r["Status"] == "available" and "SUPPLEMENT" not in r["Dimension"]])
    write_csv(OUT / "group_statistics.csv", [{k: "N/A" if v is None else v for k, v in r.items()} for r in stats])
    write_csv(OUT / "by_fold.csv", folds)
    write_csv(OUT / "by_method.csv", by_method)
    write_csv(OUT / "group_membership.csv", memberships)
    original_layout = []
    for dimension, group in RS_GROUPS:
        revised = "operation_window_relation" if dimension == "composition_type" else dimension
        match = next((r for r in paper if r["Dimension"] == revised and r["Group"] == group), None)
        original_layout.append({"Dimension": dimension, "Group": group,
                                **{m: match[m] if match else "N/A" for m in METRICS[1:]},
                                "Status": match["Status"] if match else "taxonomy_not_used_in_current_definition"})
    write_csv(OUT / "table7_original_layout_comparison.csv", original_layout)
    return paper


def main():
    labels, pairs, paths, legacy, sources = annotate()
    # Freeze labels before accessing predictions, so performance cannot set groups.
    write_csv(OUT / "labels.csv", labels)
    write_csv(OUT / "temporal_pairs.csv", pairs)
    write_jsonl(OUT / "path_evidence.jsonl", paths)
    write_csv(OUT / "legacy_label_comparison.csv", legacy)
    paper = aggregate(labels)
    multi = [r for r in labels if r["root_entity_count"] > 1]
    coverage = {field: dict(Counter(r[field] for r in multi)) for field in (
        "fault_category", "operation_window_relations", "request_path_relation", "interaction_pattern", "path_status")}
    for path in (Path(__file__), ROOT / "rootmosaic_eval/paper_group_tables.py",
                 ROOT / "rootmosaic_eval/metrics.py", ROOT / "rootmosaic_eval/prepare_rmrs.py",
                 RS / "per_case.csv", OUT / "labels.csv"):
        sources[str(path.relative_to(ROOT))] = sha256_file(path)
    audit = {"version": VERSION, "samples": len(labels), "multi_entity_samples": len(multi),
             "temporal_pairs": len(pairs), "coverage": coverage, "baseline_methods": list(NAMES),
             "prediction_rows_independently_rescored": 345 * 12,
             "changed_roots_vs_old": dict(Counter(r["mapping_status"] for r in legacy)),
             "temporal_disagreements_with_draft": sum(r["relation"] != r["draft_relation"] for r in pairs),
             "timing_sensitivity": {str(t): sum(r["relation"] != r[f"relation_tolerance_{t}s"] for r in pairs) for t in (1, 2)},
             "sources": [{"path": p, "sha256": h} for p, h in sorted(sources.items())]}
    write_json(OUT / "audit.json", audit)
    supported = [r for r in paper if r["Status"] == "available" and "SUPPLEMENT" not in r["Dimension"]]
    notes = ["# RM-RS RQ3: evidence-indexed labels and metrics", "",
             "Version: " + VERSION, "", "## Scope and aggregation", "",
             "This directory supersedes the RM-RS RQ3 table in paper_tables_5_7_recomputed. "
             "RQ1, RQ2, RQ4 and RM-TT are unchanged. The old file is retained as an audit snapshot.", "",
             "345 samples are indexed; RQ3 uses the 195 multi-entity samples. Existing 12-method predictions "
             "are unchanged. Compute sample means per method per occupied fold, average methods equally, "
             "then average occupied folds. No empty-fold zero imputation. group_statistics.csv includes "
             "fold SD, pooled alternatives and counts. by_method.csv is supplementary; main tables group by relation.", "",
             "## Recomputed supported groups", "", table_markdown(supported), "",
             "## Temporal semantics", "",
             "Primary timing uses metadata injected_at/recovered_at: successful operation-return bounds, "
             "NOT verified physical-effect boundaries. All pairs are evaluated with half-open intervals. "
             "At exact recorded precision, equal starts AND ends => simultaneous; otherwise containment => nested; "
             "positive overlap => partial_overlap; no overlap (including touching) => staggered. "
             "This preserves the old four-label interval convention. It must not be described as a physical "
             "simultaneity test. Onset alignment is separately recorded in temporal_pairs.csv. "
             "One- and two-second endpoint-equality tolerances are sensitivity checks, not calibrated clock uncertainty.", "",
             "Three-fault cases contribute once per distinct supported pair-relation group, never once per pair. "
             "Groups are non-exclusive; their sample counts must not be added as independent runs. "
             "Planned-window results are separate supplements, never substituted for operation windows.", "",
             "## Paths and interactions", "",
             "Path evidence is scoped to captured traces during the full during_fault observation phase. "
             "A same_request_path label needs one actual parent-child span chain containing all target entities. "
             "HTTP client spans with a recorded response may witness an uninstrumented destination via http.url; "
             "mysql client spans witness the database entity. Trace IDs and span IDs are retained. "
             "No service-edge stitching across requests, host placement assumptions, or static-topology inference is used.", "",
             "A subset-only witness is retained separately, not promoted to exclusive partially_shared_path: "
             "partial capture cannot rule out an unobserved all-root chain. No shared-chain observation also does "
             "not prove different_request_path. Such cases stay unknown. The manuscript's ancestor_descendant, "
             "disjoint_paths and same_component table labels do not match its Section 3.3.2 vocabulary; "
             "this output uses the latter and does not silently equate these taxonomies.", "",
             "The release metadata and pair-annotation drafts provide no verified interaction classifications. "
             "Old labels are preserved for comparison only, even when root sets match; timing, parameters, "
             "workloads and observation channels can differ. Baseline misses are never evidence of fault_masking. "
             "Unknown interaction/path rows in rq3_all_groups.csv describe coverage, not valid relation groups "
             "for mechanistic conclusions. They are excluded from rq3_paper_supported.csv.", "",
             "## Files", "",
             "- labels.csv: sample-indexed new labels, scope/status and evidence references.",
             "- temporal_pairs.csv: operation and planned intervals, pair relations and sensitivity checks.",
             "- path_evidence.jsonl: positive trace-chain witnesses.",
             "- legacy_label_comparison.csv: old labels and entity-set comparability, without automatic inheritance.",
             "- rq3_paper_supported.csv: paper-ready numeric groups with explicit scope limits above.",
             "- table7_rq3_rmrs.csv: compact main table using the manuscript's textual path vocabulary.",
             "- table7_original_layout_comparison.csv: old Table 7 row order, with operation-window "
             "results inserted and unmatched taxonomy rows explicitly unavailable.",
             "- rq3_all_groups.csv: all requested relation labels, empty and unknown coverage, and planned-time supplement.",
             "- audit.json: coverage, rule version and SHA-256 provenance.", "",
             "Reproduce: `python -m rootmosaic_eval.annotate_rmrs_rq3`. Runs serially; no model training. "
             "Source labels, source dataset, previous tables and manuscript PDF are not overwritten."]
    (OUT / "README.md").write_text("\n".join(notes) + "\n", encoding="utf-8")
    print(json.dumps({k: v for k, v in audit.items() if k != "sources"}, indent=2), flush=True)
    print(table_markdown(supported), flush=True)


if __name__ == "__main__":
    main()
