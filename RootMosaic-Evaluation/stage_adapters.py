"""Create the legacy adapter input layout in an isolated directory, without network access."""
import argparse
import hashlib
import json
from pathlib import Path
from shutil import copytree, copyfile

ROOT = Path(__file__).resolve().parent


def apply_fixes(source):
    recipe = json.loads((ROOT/"adapters/multirca_bench/baselines/eadro/SOURCE.json").read_text())
    raw = source.read_bytes()
    content = raw.decode("utf-8-sig").replace("\r\n","\n")
    candidates = (raw, content.encode(), content.replace("\n","\r\n").encode())
    if recipe["original_sha256"] not in {hashlib.sha256(c).hexdigest() for c in candidates}:
        raise ValueError("Unexpected Eadro source revision")
    for old,new in recipe["fixes"].items():
        content = content.replace(old,new)
    content = "# Upstream Eadro model with documented runtime-only fixes; see SOURCE.json.\n"+content
    data = content.replace("\n","\r\n").encode()
    if hashlib.sha256(data).hexdigest()!=recipe["patched_model_sha256"]:
        raise ValueError("Patched Eadro checksum failed")
    return data


def stage(dest, model=None):
    patched = apply_fixes(model) if model else None
    dest.mkdir(parents=True)
    base = dest/"workspace/trainticket/datasets/k8s-v3.1-main"
    for package in ("multirca_bench", "rootmosaic_eval"):
        copytree(ROOT/"adapters"/package, dest/package)
    copytree(ROOT/"adapters/tools",base/"tools")
    topology = dest/"workspace/trainticket/manifests/k8s-v3.1-contacts-topology.json"
    topology.parent.mkdir(parents=True)
    copyfile(ROOT/"config/RM-TT/topology.json",topology)
    copyfile(ROOT/"adapters/tt_baro.py",dest/"tt_baro.py")
    copyfile(ROOT/"config/RM-TT/baro.json",dest/"baro.json")
    copyfile(ROOT/"config/RM-TT/index.jsonl",base/"index.jsonl")
    if patched:
        (dest/"multirca_bench/baselines/eadro/model.py").write_bytes(patched)
    for ds,name in [("RM-TT","rm_tt"),("RM-RS","rm_rs_20261001")]:
        inputs = ROOT/"data"/ds
        target = dest/"outputs/rootmosaic_eval"/name
        target.mkdir(parents=True)
        copyfile(inputs/"folds.json",target/"fold_manifest.json")
        copyfile(inputs/"entities.json",target/"entity_registry.json")
        copyfile(inputs/"canonical_cases.jsonl",target/"canonical_cases.jsonl")
        for item in json.loads((inputs/"folds.json").read_text())["folds"]:
            fid = "F"+str(item["fold"]).removeprefix("F")
            sub = target/fid
            sub.mkdir()
            (sub/"metadata.json").write_text(json.dumps(item),encoding="utf-8")
            ids = json.dumps(item["test_sample_ids"])
            (sub/"test_sample_ids.json").write_text(ids,encoding="utf-8")
            (target/(fid+".json")).write_text(ids,encoding="utf-8")
    print("Adapter workspace ready:",dest)


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("destination",type=Path,help="New directory outside this artifact")
    parser.add_argument("--eadro-original",type=Path,help="Upstream Eadro codes/model.py")
    args=parser.parse_args()
    if ROOT in args.destination.resolve().parents:
        parser.error("Choose a new directory outside this artifact")
    stage(args.destination,args.eadro_original)
