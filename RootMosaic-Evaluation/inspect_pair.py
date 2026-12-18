"""Inspect the held-out predictions behind one RQ4 paired observation."""
import argparse
import json

from reproduce import ROOT, check, fold, indexed, load, read, split, verify_folds


def inspect_pair(dataset, method, pair_id=None):
    data = ROOT / "data" / dataset
    cfg = ROOT / "config" / dataset
    cases = indexed(read(data / "cases.csv"), "sample_id")
    verify_folds(data, cases, cfg)
    pairs = indexed([json.loads(s) for s in (data / "pairs.jsonl").read_text(encoding="utf-8").splitlines()], "pair_id")
    if pair_id is None:
        pair_id = next(iter(pairs))
    check(pair_id in pairs, f"Unknown {dataset} pair {pair_id}")
    pair = pairs[pair_id]
    predictions = indexed(read(data / "predictions" / (method + ".csv")), "sample_id")
    target = pair["target_entity"]
    result = {k: pair[k] for k in ("pair_id", "target_entity", "fault_type", "injection_mechanism",
                                    "replicate_id", "same_fold")}
    result.update(dataset=dataset, method=method)
    for side, other in [("single", "multi"), ("multi", "single")]:
        sid = pair[side + "_sample_id"]
        counterpart = pair[other + "_sample_id"]
        pred = predictions[sid]
        fid = fold(pred["fold"])
        check(fid == pair[side + "_fold"] == fold(cases[sid]["fold"]), "Fold mismatch")
        check(target in split(cases[sid]["truth_entities"]), "Unexpected target")
        ranking = split(pred["predicted_entities"])
        row = dict(sample_id=sid, test_fold=fid, status=pred["status"], top_three=ranking[:3],
                   target_rank=ranking.index(target) + 1 if target in ranking else None,
                   hit_at_3=target in ranking[:3])
        fitting_ids = None
        if method == "eadro":
            record = next(x for x in load(cfg / "eadro.json")["folds"] if fold(x["fold"]) == fid)
            fitting_ids = record["train_single"]
            row["checkpoint_sha256"] = record["provenance"]["checkpoint_sha256"]
            row["selection"] = record["provenance"]["checkpoint_selection"]
        elif method == "diagfusion" and dataset == "RM-RS":
            fitting_ids = load(cfg / fid / "diagfusion.json")["training_ids"]
        if fitting_ids is not None:
            check(sid not in fitting_ids, "Test sample in its own localization fit")
            row["self_in_localization_training"] = False
            row["counterpart_in_localization_training"] = counterpart in fitting_ids
        result[side] = row
    check(result["same_fold"] == (result["single"]["test_fold"] == result["multi"]["test_fold"]),
          "Inconsistent fold pairing")
    result["transition"] = "n" + "".join(str(int(result[side]["hit_at_3"])) for side in ("single", "multi"))
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", choices=["RM-TT", "RM-RS"], default="RM-TT")
    parser.add_argument("--method", choices=sorted(load(ROOT / "config/methods.json")), default="eadro")
    parser.add_argument("--pair-id", help="Exact ID from pairs.jsonl. Omit to inspect the first pair.")
    options = parser.parse_args()
    print(json.dumps(inspect_pair(options.dataset, options.method, options.pair_id), indent=2))
