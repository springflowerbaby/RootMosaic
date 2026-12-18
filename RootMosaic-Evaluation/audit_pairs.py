"""Verify the two frozen pairing procedures and report annotation counts."""
from collections import Counter
import json
from reproduce import ROOT, read, check, indexed
from rootmosaic_eval.report_rmrs_345 import build_pairs


def lines(file):
    return [json.loads(x) for x in file.read_text(encoding="utf-8").splitlines()]


def audit():
    tt = ROOT/"data/RM-TT"
    rs = ROOT/"data/RM-RS"
    candidates = read(tt/"pair_candidates.csv")
    chosen = []
    for p in candidates:
        keep = (p["parameter_comparability"]=="VERIFIED_EQUAL" and
                p["workload_comparability"]=="VERIFIED_CONFIG_EQUAL" and
                p["window_comparability"]=="VERIFIED_CONFIG_EQUAL")
        check(keep == (p["formal_comparability_ready"]=="True"), "TT eligibility mismatch")
        if keep:
            chosen.append(p)
    keys = ["single_sample_id","multi_sample_id","target_entity","fault_type","injection_mechanism"]
    ref = indexed(lines(tt/"pairs.jsonl"), "pair_id")
    check(indexed(chosen,"pair_id").keys()==ref.keys(), "TT pair IDs")
    for r in chosen:
        check(all(r[k]==ref[r["pair_id"]][k] for k in keys), "TT pair metadata")
    print(f"RM-TT: {len(chosen)} retained from {len(candidates)} original candidates")
    inputs = indexed(lines(rs/"pair_inputs.jsonl"), "sample_id")
    pairs,excluded = build_pairs(inputs)
    ref = indexed(lines(rs/"pairs.jsonl"),"pair_id")
    check(indexed(pairs,"pair_id").keys()==ref.keys(), "RS pair IDs")
    for r in pairs:
        original = ref[r["pair_id"]]
        for key,v in r.items():
            if key.endswith("_fold"):
                v = "F"+str(v).removeprefix("F")
            check(original[key]==v, f"RS mismatch {r['pair_id']} {key}")
    check(read(rs/"excluded_pairs.csv")==excluded, "RS exclusions")
    print(f"RM-RS: {len(pairs)} retained, {len(excluded)} excluded")
    ann = ROOT/"annotations"
    table = read(ann/"interaction_and_role_labels.csv")
    control = read(ann/"scenario_controls.csv")
    check(len(table)==len(control)==71, "Scenario coverage")
    for ds,path,field in [("RM-TT","tt_adjudication.csv","final_interaction"),
                          ("RM-RS","rs_design_vs_analysis.csv","public_interaction")]:
        ref = indexed(read(ann/path),"scenario_id")
        subset = indexed([r for r in table if r["dataset"]==ds],"scenario")
        check(ref.keys()==subset.keys(),"Annotation coverage")
        check(all(r["interaction"]==ref[k][field] for k,r in subset.items()),"Interaction mismatch")
        print(ds,"scenario labels",dict(Counter(r["interaction"] for r in subset.values())))
        print(ds,"roles per design",dict(Counter(role for r in subset.values() for role in r["roles"].split("|"))))
    print("Scenarios with isolated counterparts for each fault:",
          sum(int(x["all_have_singles"]) for x in control))


if __name__=="__main__":
    audit()
