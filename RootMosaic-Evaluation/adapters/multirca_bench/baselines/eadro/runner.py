"""Train the patched upstream Eadro network on provenance-checked fold features.

No sklearn fallback, fabricated modalities, test-label checkpoint selection or
truth-dependent ranking truncation. See docs/eadro-correction.md for the input contract.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import random
import time
from functools import lru_cache

import numpy as np

from rootmosaic_eval.method_identity import EADRO_IMPLEMENTATION, validate_method_identity

MODALITIES = {"metrics": "observed_metrics", "traces": "observed_spans", "logs": "log_template_hawkes"}


def sha256(path):
    path = Path(path).resolve()
    stat = path.stat()
    return _file_digest(str(path), stat.st_size, stat.st_mtime_ns)


@lru_cache(maxsize=30000)
def _file_digest(path, size, mtime):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def read_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8-sig"))


def checked_artifact(base, artifact):
    path = (base / artifact["path"]).resolve()
    if sha256(path) != artifact["sha256"]:
        raise ValueError(f"Artifact hash mismatch: {path}")
    return path


def load_features(base, row, metadata):
    path = checked_artifact(base, row["features"])
    with np.load(path, allow_pickle=False) as data:
        arrays = {k: np.asarray(data[k], dtype=np.float32) for k in MODALITIES}
    n, t, m, e = len(metadata["entities"]), metadata["length"], metadata["metric_num"], metadata["event_num"]
    shapes = {"metrics": (n, t, m), "traces": (n, t, 1), "logs": (n, e)}
    for key, array in arrays.items():
        if array.shape != shapes[key] or not np.isfinite(array).all():
            raise ValueError(f"Invalid {key} tensor for {row['sample_id']}: {array.shape}, expected {shapes[key]}")
    return arrays


def validate_inputs(input_manifest, fold_manifest):
    manifest = read_json(input_manifest)
    frozen = read_json(fold_manifest)
    if manifest.get("schema_version") != "rootmosaic-eadro-input.v1":
        raise ValueError("Expected rootmosaic-eadro-input.v1; legacy metric-proxy chunks are not accepted")
    if manifest.get("fold_manifest_sha256") != sha256(fold_manifest):
        raise ValueError("Input features do not match the frozen fold manifest")
    if manifest.get("dataset") != frozen.get("dataset"):
        raise ValueError("Dataset identity mismatch")
    if manifest.get("modalities") != MODALITIES:
        raise ValueError("Real metric/span/log-template Hawkes sources are required")
    for key, minimum in [("length", 2), ("metric_num", 1), ("event_num", 1)]:
        if not isinstance(manifest.get(key), int) or manifest[key] < minimum:
            raise ValueError(f"Invalid tensor dimension {key}")
    entities = manifest["entities"]
    if len(entities) < 2 or len(entities) != len(set(entities)):
        raise ValueError("Candidate entity registry must be fixed and unique")
    if manifest.get("candidate_source") != "frozen_entity_registry":
        raise ValueError("Candidates must come from a frozen registry, not per-case truth")
    registry = read_json(checked_artifact(input_manifest.parent, manifest["entity_registry"]))
    if entities != [row["entity_id"] for row in registry["entities"]]:
        raise ValueError("Candidate order differs from the frozen entity registry")
    expected = {str(f["fold"]): set(f["test_sample_ids"]) for f in frozen["folds"]}
    if len(expected) != len(frozen["folds"]) or set(expected) != {str(f["fold"]) for f in manifest["folds"]}:
        raise ValueError("Fold IDs differ from the frozen manifest")
    if len(manifest["folds"]) != len(expected):
        raise ValueError("Duplicate feature folds")
    all_test = [s for f in frozen["folds"] for s in f["test_sample_ids"]]
    if len(all_test) != len(set(all_test)):
        raise ValueError("Frozen test folds overlap")
    base = input_manifest.parent
    seen_scenarios = {}
    for fold in manifest["folds"]:
        fid = str(fold["fold"])
        train, test = fold["train"], fold["test"]
        train_ids, test_ids = [r["sample_id"] for r in train], [r["sample_id"] for r in test]
        if len(train_ids) != len(set(train_ids)) or len(test_ids) != len(set(test_ids)):
            raise ValueError(f"Duplicate samples in {fid}")
        if set(test_ids) != expected[fid] or set(train_ids) & set(test_ids):
            raise ValueError(f"Invalid train/test membership in {fid}")
        if not (set(all_test) - expected[fid]).issubset(train_ids):
            raise ValueError(f"Missing training fault samples in {fid}; filtering belongs in the explicit label policy")
        if {r["scenario_id"] for r in train} & {r["scenario_id"] for r in test}:
            raise ValueError(f"Scenario leakage in {fid}")
        for row in test:
            scenario = row["scenario_id"]
            if scenario in seen_scenarios and seen_scenarios[scenario] != fid:
                raise ValueError(f"Scenario split across test folds: {scenario}")
            seen_scenarios[scenario] = fid
        for row in train:
            roots = row["truth_entities"]
            if len(roots) != len(set(roots)) or not set(roots).issubset(entities):
                raise ValueError(f"Invalid training roots for {row['sample_id']}")
        # Hash-check original modality files and train-only learned preprocessing.
        for key in MODALITIES:
            sources = fold["source_artifacts"].get(key, [])
            if not sources:
                raise ValueError(f"Missing {key} source evidence in {fid}")
            for artifact in sources:
                checked_artifact(base, artifact)
        preprocessing = fold["preprocessing"]
        if preprocessing.get("log_encoder") != "HawkesADM4" or preprocessing.get("trace_feature") != "span_latency":
            raise ValueError("Eadro preprocessing must use log Hawkes features and observed span latency")
        fit_ids = set(train_ids)
        if preprocessing.get("fit_policy") == "single_root_only":
            fit_ids = {r["sample_id"] for r in train if len(r["truth_entities"]) <= 1}
        if set(preprocessing["fit_sample_ids"]) != fit_ids:
            raise ValueError("Preprocessing must be fitted on this fold's training partition only")
        checked_artifact(base, preprocessing["artifact"])
        edges = fold["edges"]
        if len(edges) != 2 or not edges[0] or len(edges[0]) != len(edges[1]):
            raise ValueError("Invalid graph edges")
        if any(not isinstance(i, int) or not 0 <= i < len(entities) for side in edges for i in side):
            raise ValueError("Graph node index outside entity registry")
        if not any(a != b for a, b in zip(*edges)):
            raise ValueError("A self-loop-only placeholder is not an Eadro dependency graph")
        if fold.get("graph_source") not in {"observed_training_traces", "declared_system_topology"}:
            raise ValueError("Graph must have an explicit telemetry/topology source")
        checked_artifact(base, fold["graph_artifact"])
        for row in train + test:
            load_features(base, row, manifest)
    return manifest


def train_fold(manifest, fold, base, output, args):
    import torch
    import dgl
    from .model import MainModel

    seed = args.seed
    random.seed(seed)
    np.random.seed(seed)
    torch.manual_seed(seed)
    dgl.seed(seed)
    device = torch.device(args.device)
    torch.set_num_threads(getattr(args, "threads", 4))
    entities = manifest["entities"]
    index = {name: i for i, name in enumerate(entities)}
    train = fold["train"]
    if args.label_policy == "single_root_only":
        train = [r for r in train if len(r["truth_entities"]) <= 1]
    if not train or not any(r["truth_entities"] for r in train):
        raise ValueError(f"No eligible faulty training samples in {fold['fold']}")
    if not any(not r["truth_entities"] for r in train):
        raise ValueError("Eadro's anomaly head requires normal training chunks; none were supplied")

    def graph(row):
        g = dgl.graph(tuple(fold["edges"]), num_nodes=len(entities))
        g = dgl.add_self_loop(dgl.remove_self_loop(g))
        for key, value in load_features(base, row, manifest).items():
            g.ndata[key] = torch.from_numpy(value)
        return g

    graphs = {r["sample_id"]: graph(r) for r in train}
    config = dict(chunk_lenth=manifest["length"], self_attn=True, log_dim=16,
                  fuse_dim=128, alpha=0.5, trace_hiddens=[64], trace_kernel_sizes=[2],
                  metric_hiddens=[64], metric_kernel_sizes=[2], graph_hiddens=[64],
                  attn_head=4, locate_hiddens=[64], detect_hiddens=[64])
    model = MainModel(manifest["event_num"], manifest["metric_num"], len(entities), device, **config).to(device)
    optimizer = torch.optim.Adam(model.parameters(), lr=args.lr)
    rng = random.Random(seed)
    losses = []
    started = time.perf_counter()
    for epoch in range(args.epochs):
        model.train()
        order = list(train)
        rng.shuffle(order)
        total = 0.0
        for start in range(0, len(order), args.batch_size):
            rows = order[start:start + args.batch_size]
            g = dgl.batch([graphs[r["sample_id"]] for r in rows]).to(device)
            optimizer.zero_grad()
            if args.label_policy == "single_root_only":
                labels = torch.tensor([index[r["truth_entities"][0]] if r["truth_entities"] else -1 for r in rows], device=device)
                loss = model(g, labels)["loss"]
            else:
                # Explicit extension: average CE over all true roots; never select the first root.
                embedding = model.encoder(g)
                logits = model.localizer(embedding)
                target = torch.zeros_like(logits)
                for i, row in enumerate(rows):
                    roots = row["truth_entities"]
                    for entity in roots:
                        target[i, index[entity]] = 1.0 / len(roots)
                faulty = target.sum(dim=1) > 0
                local = -(target * torch.log_softmax(logits, -1)).sum(-1)
                local = local[faulty].mean() if faulty.any() else logits.sum() * 0.0
                detect = model.detecter_criterion(model.detecter(embedding), faulty.long())
                loss = model.alpha * detect + (1 - model.alpha) * local
            if not torch.isfinite(loss):
                raise RuntimeError("Non-finite Eadro training loss; no fallback was run")
            loss.backward()
            optimizer.step()
            total += float(loss.detach()) * len(rows)
        losses.append(total / len(order))
        print(f"{fold['fold']} epoch={epoch + 1}/{args.epochs} loss={losses[-1]:.6f}", flush=True)
    checkpoint = output / f"{fold['fold']}.pt"
    torch.save({"state_dict": model.state_dict(), "config": config, "entities": entities,
                "label_policy": args.label_policy, "train_sample_ids": [r["sample_id"] for r in train],
                "epochs": args.epochs, "lr": args.lr, "seed": seed}, checkpoint)
    provenance = {
        "implementation": EADRO_IMPLEMENTATION, "modalities": MODALITIES,
        "model_sha256": sha256(Path(__file__).with_name("model.py")),
        "checkpoint_sha256": sha256(checkpoint), "input_manifest_sha256": sha256(args.input_manifest),
        "fold_manifest_sha256": sha256(args.fold_manifest), "label_policy": args.label_policy,
        "checkpoint_selection": "fixed_epochs_train_only", "ranking_policy": "localizer_all_entities",
        "torch_version": torch.__version__, "dgl_version": dgl.__version__,
    }
    method = "eadro" if args.label_policy == "single_root_only" else "eadro_multiroot_ce"
    predictions = []
    model.eval()
    with torch.no_grad():
        for row in fold["test"]:
            before = time.perf_counter()
            # No test truth or R is supplied to the model, loss, or ranking function.
            embedding = model.encoder(dgl.batch([graph(row)]).to(device))
            scores = torch.softmax(model.localizer(embedding), -1)[0].cpu().tolist()
            order = sorted(range(len(entities)), key=lambda i: (-scores[i], i))
            item = dict(schema_version="rootmosaic-prediction.v1", dataset=manifest["dataset"],
                        method=method, source_method=method, sample_id=row["sample_id"], fold=str(fold["fold"]),
                        status="ok", error="", method_provenance=provenance,
                        runtime_seconds=time.perf_counter() - before,
                        ranking=[dict(candidate=entities[i], rank=j + 1, score=scores[i]) for j, i in enumerate(order)])
            validate_method_identity(method, item)
            predictions.append(item)
    return predictions, dict(fold=fold["fold"], training_samples=len(train),
                            excluded_multi_root_training=len(fold["train"]) - len(train),
                            test_samples=len(predictions), losses=losses,
                            runtime_seconds=time.perf_counter() - started, provenance=provenance)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-manifest", type=Path, required=True)
    parser.add_argument("--fold-manifest", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--label-policy", choices=["single_root_only", "uniform_root_ce"], default="single_root_only")
    parser.add_argument("--preflight-only", action="store_true")
    parser.add_argument("--epochs", type=int, default=50)
    parser.add_argument("--batch-size", type=int, default=32)
    parser.add_argument("--lr", type=float, default=0.001)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--device", default="cpu")
    parser.add_argument("--threads", type=int, default=4)
    args = parser.parse_args()
    if min(args.epochs, args.batch_size) <= 0 or args.lr <= 0:
        parser.error("epochs, batch-size and lr must be positive")
    manifest = validate_inputs(args.input_manifest, args.fold_manifest)
    if args.preflight_only:
        print(json.dumps(dict(status="input_contract_passed", folds=len(manifest["folds"]))))
        return
    if args.output_dir.exists() and any(args.output_dir.iterdir()):
        raise FileExistsError("Use a new output directory; existing results will not be overwritten")
    args.output_dir.mkdir(parents=True, exist_ok=True)
    predictions, audits = [], []
    for fold in manifest["folds"]:
        rows, audit = train_fold(manifest, fold, args.input_manifest.parent, args.output_dir, args)
        predictions.extend(rows)
        audits.append(audit)
    method = "eadro" if args.label_policy == "single_root_only" else "eadro_multiroot_ce"
    destination = args.output_dir / "predictions"
    destination.mkdir()
    (destination / f"{method}.jsonl").write_text("".join(json.dumps(r) + "\n" for r in predictions), encoding="utf-8")
    (args.output_dir / "run_manifest.json").write_text(json.dumps(dict(method=method, folds=audits), indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
