"""Shared CLI used by the twelve independent method entry points."""
import argparse
import json
import subprocess
import sys
from pathlib import Path

from reproduce import ROOT, METRICS, check, fold, indexed, load, paired, read, save, score_ranking, split, summarize, verify_folds


def replay(config, ds, output):
    m = config["id"]
    data = ROOT / "data" / ds
    cases = indexed(read(data / "cases.csv"), "sample_id")
    verify_folds(data, cases, ROOT / "config" / ds)
    preds = indexed(read(ROOT / config["datasets"][ds]["predictions"]), "sample_id")
    check(preds.keys() == cases.keys(), "Prediction coverage mismatch")
    scores, ranks, folds, details, obs = {}, {}, [], [], []
    for sid, p in preds.items():
        case = cases[sid]
        check(fold(p["fold"]) == fold(case["fold"]), "Prediction fold mismatch")
        ranks[m, sid] = split(p["predicted_entities"])
        scores[m, sid] = score_ranking(ranks[m, sid], split(case["truth_entities"]))
        details.append(dict(sample_id=sid, fold=fold(p["fold"]), status=p["status"],
                            **{k:scores[m, sid][k] for k in METRICS}))
    row = summarize(ds, m, list(cases), cases, scores, [m], METRICS, 4, "method", folds)
    transitions = paired(data, cases, ranks, {m:config["name"]}, obs)
    target = output / m / ds
    target.mkdir(parents=True, exist_ok=True)
    for file, rows in [("table4", [row]), ("by_fold", folds), ("per_case", details),
                       ("figure5", transitions), ("paired_observations", obs)]:
        save(target / (file + ".csv"), rows)
    print(f"{ds} {m}  n={len(cases)}  pairs={len(obs)}  FullHit@R={row['FullHit@R']:.4f}")


def commands(config, ds, args):
    """Return argument vectors. Source runners execute only with --action native."""
    tt = ds == "RM-TT"
    m = config["id"]
    dataset = config["datasets"][ds]
    f = "F" + str(args.fold)
    b = "workspace/trainticket/datasets/k8s-v3.1-main"
    raw = b + ("/RM-TT" if tt else "/RM-RS/RecShop_M1_v1.0_345_20261001/traditional")
    ext = b + "/baselines_src/"
    splits = "outputs/rootmosaic_eval/" + ("rm_tt" if tt else "rm_rs_20261001")
    mf = splits + "/fold_manifest.json"
    ids = splits + "/" + f + "/test_sample_ids.json"
    base = "reruns/" + ds + "/" + f
    dest = base + "/" + m
    selection = ["--mrcbench-root", raw, "--include-sample-ids", ids, "--min-roots", "1"]
    def tool(name, *params):
        return [sys.executable, b + "/tools/" + name + ".py", *map(str, params)]
    settings = {}
    for path in dataset["records"]:
        if f"/{f}/" in path or "/F" not in path:
            settings.update(load(ROOT / path))
    if m == "baro":
        if tt:
            return {"score": [sys.executable, "tt_baro.py", f]}
        return {"score":tool("run_baro_mrcbench", *selection, "--baro-root", ext+"baro", "--output-dir", dest)}
    if tt and m in ("diagfusion", "dycause", "nezha"):
        return {"score":tool("run_mrcbench_adapter_baselines", *selection, "--metadata", splits+"/"+f+"/metadata.json",
                             "--methods", m, "--output-root", base)}
    if m in ("microrank", "tracerca", "e_diagnosis", "rcd") or (m=="circa" and tt):
        kind = "trace" if m in ("microrank","tracerca") else "metric"
        cmd = tool("run_rcaeval_"+kind+"_mrcbench", *selection, "--methods", m,
                   "--rcaeval-root", ext+"RCAEval", "--output-root", base)
        if m=="rcd":
            cmd += ["--rcd-max-points",str(settings["rcd_max_points"])]
        return {"score":cmd}
    if m=="circa":
        return {"score":tool("run_rmrs_circa_repair", "--metric-profile",settings["metric_profile"])}
    if m=="nezha":
        return {"score":tool("run_rmrs_nezha_repair")}
    if m=="dycause":
        return {"score":tool("run_rmrs_dycause_repair")}
    if m=="diagfusion":
        return {"prepare":tool("prepare_rmrs_diagfusion_events"),
                "score":tool("run_rmrs_diagfusion","--protocol",settings["training_protocol"],
                             "--fold",args.fold,"--epochs",settings["max_epochs"])}
    if m=="lagrca":
        chunk_dir = "reruns/" + ds + "/chunks"
        prefix = "MRCBENCH_" + ("MR1" if tt else "RMRS") + "_LAGRCA"
        if tt:
            prep = tool("prepare_eadro_cv_mrcbench","--mrcbench-root",raw,"--eadro-root","reruns/"+ds,
                        "--folds",4,"--fold-sample-ids-dir",splits,"--output-prefix",prefix)
        else:
            prep = tool("prepare_lagrca_rmrs","--mrcbench-root",raw,"--fold-dir",splits,"--output-root",chunk_dir)
        run = tool("run_lagrca_mrcbench","--lagrca-root",ext+"LagRCA","--chunk-dir",chunk_dir+"/"+prefix+"_"+f,
                   "--output-dir",dest)
        for key in ("epochs","normal_steps","normal_row_stride","max_train_rows","grad_clip","adj_mode"):
            run += ["--"+key.replace("_","-"), str(settings[key])]
        return {"prepare":prep,"score":run}
    if m=="eadro":
        directory = "reruns/"+ds+"/eadro"
        mod = "multirca_bench.baselines.eadro."
        prepare = [sys.executable,"-m",mod+("prepare_rmtt" if tt else "prepare_rmrs"),
                   "--dataset-root", b if tt else raw, "--fold-manifest",mf,
                   "--output-dir",directory+"/features","--hawkes-python",args.hawkes_python,
                   "--hawkes-deps",args.hawkes_deps]
        if tt:
            prepare.extend(["--entity-registry",splits+"/entity_registry.json",
                            "--topology","workspace/trainticket/manifests/k8s-v3.1-contacts-topology.json"])
        run = [sys.executable,"-m",mod+"runner","--input-manifest",directory+"/features/input_manifest.json",
               "--fold-manifest",mf,"--output-dir",directory+"/model","--label-policy","single_root_only",
               "--epochs",str(settings["epochs"]),"--batch-size",str(settings["batch_size"]),
               "--lr",str(settings["learning_rate"]),"--seed",str(settings["seed"]),"--threads","4"]
        return {"prepare":prepare,"score":run}
    if m=="causelens":
        graph = dest+"_graph"
        if tt:
            prepare = tool("prepare_causelens_mrcbench",*selection,"--output-dir",graph+"/graph")
        else:
            prepare = tool("prepare_causelens_rmrs","--fold-manifest",mf,"--fold",args.fold,"--output-dir",graph)
        # Training options not recorded in the run logs must come from the user.
        return {"prepare":prepare,
                "upstream":tool("run_causelens_compat","--causelens-root",ext+"CauseLens",
                                "--legacy-site-packages",args.legacy_site,*args.upstream_args),
                "score":tool("evaluate_causelens_mrcbench","--mrcbench-root",raw,"--include-sample-ids",ids,
                             "--rca-json",args.rca_json or dest+"/original_rca_alpha_0.8.json",
                             "--truth-json",graph+"/mrcbench_truth.json","--output-dir",dest)}
    raise ValueError(m)


def main(folder):
    cfg = load(folder / "config.json")
    check(folder.name == cfg["id"], "Method folder and configuration disagree")
    p = argparse.ArgumentParser(description=cfg["name"]+" | RootMosaic")
    p.add_argument("--action",choices=["replay","plan","native"],default="replay")
    p.add_argument("--dataset",choices=["RM-TT","RM-RS","both"],default="both")
    p.add_argument("--out",type=Path,default=ROOT/"runs")
    p.add_argument("--workspace",type=Path,help="Path created by stage_adapters.py")
    p.add_argument("--fold",type=int,choices=range(4),default=0,help="For per-fold runners")
    p.add_argument("--step",choices=["prepare","upstream","score"],default="score")
    p.add_argument("--hawkes-python",default="python")
    p.add_argument("--hawkes-deps",default=".tmp/eadro-hawkes")
    p.add_argument("--legacy-site",default=".")
    p.add_argument("--rca-json",help="CauseLens RCA output path in the staged workspace")
    p.add_argument("--upstream-args",nargs=argparse.REMAINDER,default=[])
    args=p.parse_args()
    if args.action=="native" and (args.dataset=="both" or not args.workspace):
        p.error("native requires one --dataset and --workspace")
    for ds in (cfg["datasets"] if args.dataset=="both" else [args.dataset]):
        if args.action=="replay":
            replay(cfg,ds,args.out)
            continue
        steps=commands(cfg,ds,args)
        if args.action=="plan":
            print(json.dumps({"dataset":ds,"scope":cfg["datasets"][ds]["scope"],"steps":steps},indent=2))
            continue
        if args.step not in steps:
            p.error("Select one of: "+", ".join(steps))
        if args.step=="upstream" and not args.upstream_args:
            p.error("Supply the external CauseLens options using --upstream-args")
        workspace=args.workspace.resolve()
        if not (workspace/"outputs/rootmosaic_eval/rm_tt/fold_manifest.json").is_file():
            p.error("Invalid workspace. First run stage_adapters.py")
        subprocess.run(steps[args.step],cwd=workspace,check=True)
