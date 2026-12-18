"""Run the metric-only RM-TT BARO path in a staged adapter workspace."""
import argparse
import csv
import json
from pathlib import Path

from multirca_bench.scripts.run_tt_baro_eadro_fold4 import baro_predict, metric_service_features


def rank(fold, raw):
    base = Path("workspace/trainticket/datasets/k8s-v3.1-main")
    rows = [json.loads(line) for line in (base / "index.jsonl").read_text(encoding="utf-8").splitlines()]
    index = {row["sample_id"]: row["relative_path"] for row in rows}
    ids = Path("outputs/rootmosaic_eval/rm_tt") / fold / "test_sample_ids.json"
    services = json.loads(Path("baro.json").read_text(encoding="utf-8"))["candidate_services"]["services"]
    output = []
    for sid in json.loads(ids.read_text(encoding="utf-8")):
        path = (raw or base) / index[sid] / "raw/metrics/metrics_v2.jsonl"
        if not path.is_file() or not path.stat().st_size:
            raise FileNotFoundError(f"Missing or empty metrics for {sid}: {path}")
        features = metric_service_features(path, services)
        ranking = baro_predict({"service_features": features}, services)
        output.append([sid, fold, "ok", "|".join(x["entity"] for x in ranking)])
    dest = Path("reruns/RM-TT") / fold / "baro/rankings.csv"
    dest.parent.mkdir(parents=True, exist_ok=True)
    with dest.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(["sample_id", "fold", "status", "predicted_entities"])
        writer.writerows(output)
    print(dest, len(output))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("fold", choices=["F0", "F1", "F2", "F3"])
    parser.add_argument("--data-base", type=Path, help="Optional location of the RM-TT directory's parent")
    args = parser.parse_args()
    rank(args.fold, args.data_base)
