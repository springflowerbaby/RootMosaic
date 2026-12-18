"""Regenerate Tables 4-7 and Figure 5 data from the saved rankings. Python 3.10+."""
from pathlib import Path
from collections import Counter, defaultdict
from statistics import mean, stdev
import argparse
import csv
import json
import math
import sys

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "adapters"))
from rootmosaic_eval.metrics import score_ranking, paired_detection_metrics

METRICS = ["Hit@1", "Hit@3", "Recall@R", "FullHit@R", "NDCG@R"]


def check(ok, message):
    if not ok:
        raise ValueError(message)


def read(path):
    with path.open(encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def load(path):
    return json.loads(path.read_text(encoding="utf-8"))


def save(path, rows):
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def fold(x):
    return "F" + str(x).removeprefix("F")


def split(s):
    return list(dict.fromkeys(x for x in s.split("|") if x))


def indexed(rows, field):
    result = {r[field]: r for r in rows}
    check(len(rows) == len(result), f"Duplicate {field}")
    return result


def verify_folds(data, cases, cfg):
    seen = Counter()
    fm = load(data / "folds.json")["folds"]
    check({fold(x["fold"]) for x in fm} == {"F0","F1","F2","F3"}, "Invalid folds")
    ed = load(cfg / "eadro.json")["folds"]
    for f in fm:
        name = fold(f["fold"])
        test = {k for k,v in cases.items() if fold(v["fold"]) == name}
        train = cases.keys() - test
        seen.update(test)
        for side, ids in [("test",test), ("train",train)]:
            check(sorted(ids) == sorted(f[side+"_sample_ids"]), f"{name} {side} ID mismatch")
            check({cases[k]["scenario_id"] for k in ids} == set(f[side+"_scenario_ids"]), "Scenario mismatch")
        check(set(f["test_scenario_ids"]).isdisjoint(f["train_scenario_ids"]), "Scenario split across folds")
        singles = {k for k in train if cases[k]["root_entity_count"] == "1"}
        x = next(i for i in ed if fold(i["fold"]) == name)
        check(set(x["train_single"]) == singles and set(x["test"]) == test, "Eadro split")
        normal = {s.removesuffix("__normal") for s in x["train_normal"]}
        check(normal.isdisjoint(test), "Held-out normal window")
        if data.name == "RM-RS":
            check(normal == train, "RM-RS normal windows")
            df = load(cfg / name / "diagfusion.json")
            check(set(df["training_ids"]) == singles and set(df["test_ids"]) == test, "DiagFusion split")
    check(seen == Counter(cases.keys()), "Test coverage")


def summarize(ds, group, ids, cases, scores, methods, metrics, table, dimension, by_fold):
    buckets = defaultdict(list)
    for key in ids:
        buckets[fold(cases[key]["fold"])].append(key)
    result = dict(dataset=ds, dimension=dimension, group=group, runs=len(ids),
                  scenarios=len({cases[k]["scenario_id"] for k in ids}), folds=len(buckets))
    for metric in metrics:
        vals = []
        for fn, keys in sorted(buckets.items()):
            method_values = []
            for m in methods:
                v = mean(scores[m,k][metric] for k in keys)
                method_values.append(v)
                by_fold.append(dict(table=table,dataset=ds,group=group,fold=fn,method=m,
                                    runs=len(keys),metric=metric,value=v))
            vals.append(mean(method_values))
        result[metric] = mean(vals) if vals else "N/A"
        result[metric+"_sd"] = stdev(vals) if len(vals)>1 else "N/A"
    return result


def paired(data, cases, rankings, methods, observations):
    pairs = [json.loads(line) for line in (data/"pairs.jsonl").read_text(encoding="utf-8").splitlines()]
    indexed(pairs,"pair_id")
    ds = data.name
    check(len(pairs) == {"RM-TT":285,"RM-RS":390}[ds], "Unexpected pair count")
    rows = []
    for method, display in methods.items():
        states = Counter()
        flags = []
        for p in pairs:
            a,b = p["single_sample_id"],p["multi_sample_id"]
            target = p["target_entity"]
            check(split(cases[a]["truth_entities"]) == [target] and target in split(cases[b]["truth_entities"])
                  and int(cases[b]["root_entity_count"]) > 1, f"Wrong pair target {p['pair_id']}")
            check(cases[a]["replicate_id"] == cases[b]["replicate_id"] == p["replicate_id"], "Replicate mismatch")
            fa,fb = fold(cases[a]["fold"]),fold(cases[b]["fold"])
            check((fa,fb,fa==fb) == (p["single_fold"],p["multi_fold"],p["same_fold"]), "Wrong paired folds")
            # Reuse each run's prediction from its own held-out fold, even across matches.
            u,v = [int(target in rankings[method,k][:3]) for k in (a,b)]
            flags.append((u,v))
            states[f"n{u}{v}"] += 1
            observations.append(dict(dataset=ds,method=method,pair_id=p["pair_id"],target=target,
                                     single_sample_id=a,multi_sample_id=b,single_fold=fa,multi_fold=fb,
                                     same_fold=fa==fb,single_hit=u,multi_hit=v))
        rates = paired_detection_metrics(flags)
        row = dict(dataset=ds,method=display,valid_pairs=len(pairs))
        for key in ["n00","n01","n10","n11"]:
            row[key] = states[key]
        for key in ["SingleDetect@3","MultiDetect@3","MaskingRate@3","EnhancementRate@3","PairedDrop@3"]:
            row[key] = "N/A" if math.isnan(rates[key]) else rates[key]
        row.update(masking_denominator=states["n10"]+states["n11"],
                   enhancement_denominator=states["n00"]+states["n01"])
        rows.append(row)
    return rows


def evaluate(out):
    methods = load(ROOT/"config/methods.json")
    check(len(methods)==12,"Expected 12 methods")
    tables = {t:[] for t in (4,5,6,7)}
    figure, observations, per_case, by_fold, coverage = [],[],[],[],[]
    for ds,n in [("RM-TT",250),("RM-RS",345)]:
        data = ROOT/"data"/ds
        cases = indexed(read(data/"cases.csv"),"sample_id")
        check(len(cases)==n and set(Counter(r["scenario_id"] for r in cases.values()).values())=={5},
              f"Unexpected scenario count {ds}")
        verify_folds(data,cases,ROOT/"config"/ds)
        rankings, scores = {}, {}
        roots = {k:split(r["truth_entities"]) for k,r in cases.items()}
        for m in methods:
            pred = indexed(read(data/"predictions"/(m+".csv")),"sample_id")
            check(pred.keys()==cases.keys(),f"Missing or extra predictions {ds} {m}")
            for k,r in pred.items():
                check(fold(cases[k]["fold"])==fold(r["fold"]), "Wrong test fold")
                check(len(roots[k])==int(cases[k]["root_entity_count"]),"Wrong root count")
                rank = split(r["predicted_entities"])
                rankings[m,k] = rank
                scores[m,k] = score_ranking(rank,roots[k])
                per_case.append(dict(dataset=ds,method=m,sample_id=k,fold=fold(r["fold"]),
                                     status=r["status"],**{u:scores[m,k][u] for u in METRICS}))
            emitted = {x for k in cases for x in rankings[m,k]}
            truth = {x for k in roots for x in roots[k]}
            coverage.append(dict(dataset=ds,method=m,unique_emitted=len(emitted),
                                 empty=sum(not rankings[m,k] for k in cases),
                                 error=sum(r["status"]=="error" for r in pred.values()),
                                 roots_never_emitted="|".join(sorted(truth-emitted))))
            tables[4].append(summarize(ds,m,list(cases),cases,scores,[m],METRICS,4,"method",by_fold))
        for count in (1,2,3):
            ids = [k for k in cases if len(roots[k])==count]
            tables[5].append(summarize(ds,str(count),ids,cases,scores,methods,
                             ["Hit@1","Recall@R","NDCG@R","FullHit@R"],5,"root_count",by_fold))
        groups = defaultdict(list)
        for x in read(data/"groups.csv"):
            groups[x["Dimension"],x["Group"]].append(x["sample_id"])
        number = 6 if ds=="RM-TT" else 7
        for dim,g in load(data/"group_order.json"):
            ids=groups[dim,g]
            check(len(set(ids))==len(ids) and all(len(roots[k])>1 for k in ids), "Invalid group")
            tables[number].append(summarize(ds,g,ids,cases,scores,methods,
                                    ["Recall@R","NDCG@R","FullHit@R"],number,dim,by_fold))
        figure.extend(paired(data,cases,rankings,methods,observations))
    for number,rows in tables.items():
        save(out/f"table{number}.csv",rows)
    for name,rows in [("figure5",figure),("paired_observations",observations),("per_case",per_case),
                      ("by_method_fold",by_fold),("candidate_coverage",coverage)]:
        save(out/(name+".csv"),rows)
    print(f"Scored {len(per_case)} rankings and {len(observations)} paired observations")
    return tables,figure

def compare(out,tables,figure):
    # The manuscript is loaded only after all new values have been computed.
    computed = {(str(n),x["dataset"],x["group"]):x for n,v in tables.items() for x in v}
    diff,history = [],[]
    for row in read(ROOT/"reference/manuscript.csv"):
        n,ds,g,m = [row[k] for k in ("table","dataset","group","metric")]
        value = computed[n,ds,g][m+("_sd" if row["statistic"]=="sample_fold_sd" else "")]
        new = "N/A" if value=="N/A" else f"{value:.4f}"
        status = "unsupported_group" if new=="N/A" else ("match" if new==f"{float(row['paper']):.4f}" else "DIFFERENT")
        diff.append(dict(**row,recomputed=new,status=status))
        if ds=="RM-TT" and n in ("5","6"):
            old = read(ROOT/f"reference/historical/table{n}_method_means.csv")
            selected = [x for x in old if x.get("root_count",x.get("group"))==g]
            archived = mean(float(x[m+"_mean"]) for x in selected)
            history.append(dict(table=n,group=g,metric=m,archived=f"{archived:.4f}",
                                methods="|".join(sorted(r["method"] for r in selected)),
                                n_methods=len(selected),unified=new))
    save(out/"manuscript_comparison.csv",diff)
    save(out/"historical_aggregates.csv",history)
    ref = {(x["dataset"],x["method"]):x for x in read(ROOT/"reference/figure5.csv")}
    check(len(ref)==len(figure),"Figure 5 method count")
    for row in figure:
        prev = ref[row["dataset"],row["method"]]
        for key,value in row.items():
            if key not in ("dataset","method") and str(value)!=prev[key]:
                check(math.isclose(float(prev[key]),float(value),abs_tol=1e-12), f"Figure 5 {key}")
    print("Figure 5 verified for 24 dataset-method rows")
    print("Manuscript cells:", dict(Counter(r["status"] for r in diff)))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=ROOT/"results")
    args = parser.parse_args()
    args.out.mkdir(parents=True,exist_ok=True)
    compare(args.out,*evaluate(args.out))
