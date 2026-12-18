"""DiagFusion RM-RS integration; an explicit training protocol is required."""
from __future__ import annotations

import argparse
from collections import defaultdict
import hashlib
import json
import math
import os
from pathlib import Path
import random
import re
import sys
import time

for name in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS", "NUMEXPR_NUM_THREADS"):
    os.environ[name] = "1"
os.environ["DGLBACKEND"] = "pytorch"
os.environ["MPLBACKEND"] = "Agg"
BASE = Path(__file__).resolve().parents[1]
ROOT = BASE.parents[3]
SOURCE = BASE / "baselines_src/DiagFusion/DiagFusion-master"
OUT = ROOT / "outputs/rootmosaic_eval/rm_rs_remaining_repaired"
os.environ["DGLDEFAULTDIR"] = str(OUT / "dgl_runtime")
sys.path.insert(0, str(ROOT / ".tmp/diagfusion_py310"))
sys.path.insert(0, str(SOURCE))


def log_text(message):
    message = re.sub(r"\b\d{4}-\d\d-\d\d\b|\b\d{1,2}/[A-Za-z]{3}/\d{4}\b", "<DATE>", message)
    message = re.sub(r"\b\d\d:\d\d:\d\d(?:[.,]\d+)?\b", "<TIME>", message)
    message = re.sub(r"\b(?:\d{1,3}\.){3}\d{1,3}\b", "<IP>", message)
    return re.sub(r"\b[0-9a-fA-F]{16,}\b", "<ID>", message)


def normalize_feature_entities(feature):
    # The delivery's metric_views.py identifies this trace alias as rec-agent.
    def entity(value):
        return "rec-agent" if value == "recommendation-agent" else value

    events = defaultdict(list)
    for service, items in feature["events"].items():
        events[entity(service)].extend(items)
    return {**feature,
            "services": sorted({entity(service) for service in feature["services"]}),
            "events": dict(events),
            "logs": [[ts, entity(service), stage, message] for ts, service, stage, message in feature["logs"]],
            "topology": sorted({(entity(a), entity(b)) for a, b in feature["topology"] if entity(a) != entity(b)})}


def sentences(features, training_ids, nodes):
    from drain3 import TemplateMiner
    from drain3.template_miner_config import TemplateMinerConfig
    config = TemplateMinerConfig()
    config.profiling_enabled = False
    config.drain_max_clusters = None
    miner = TemplateMiner(config=config)
    seen_messages = set()
    for sid in sorted(training_ids):
        for _, _, _, message in features[sid]["logs"]:
            text = log_text(message)
            if text not in seen_messages:
                miner.add_log_message(text)
                seen_messages.add(text)
    result = {}
    for sid, feature in features.items():
        events = {node: list(feature["events"].get(node, [])) for node in nodes}
        groups = defaultdict(list)
        for timestamp, service, stage, message in feature["logs"]:
            if stage != "during_fault":
                continue
            cluster = miner.match(log_text(message))
            if cluster is None:
                continue
            token = "log_" + hashlib.sha256(cluster.get_template().encode()).hexdigest()[:16]
            groups[(service, token)].append(timestamp)
        # Deterministic stratification retains every template and bounds repeats.
        for (service, token), timestamps in groups.items():
            take = min(20, len(timestamps))
            for index in sorted(random.Random(2).sample(range(len(timestamps)), take)):
                events[service].append([timestamps[index], token])
        result[sid] = {node: " ".join(token for _, token in sorted(events[node])) for node in nodes}
    return result, len(miner.drain.clusters)


def fit_embeddings(texts, train_cases, nodes, directory, protocol):
    import fasttext
    import numpy as np
    from sklearn.feature_extraction.text import TfidfVectorizer
    from mrcbench_common import canonical_service

    dimensions = 100
    fault_types = sorted({fault for case in train_cases for fault in case.fault_types})
    fault_index = {fault: index for index, fault in enumerate(fault_types)}
    node_index = {node: index for index, node in enumerate(nodes)}
    groups = defaultdict(list)
    for case in train_cases:
        root_types = defaultdict(set)
        for component in case.groundtruth.get("component_ground_truth", []):
            service = canonical_service(component.get("target_component", ""))
            root_types[service].add(str(component.get("fault_type", "unknown")))
        for service in nodes:
            text = texts[case.sample_id][service]
            if not text:
                continue
            types = sorted(root_types.get(service, set()))
            if service in case.root_services and not types:
                types = list(case.fault_types)
            labels = tuple(f"__label__n{node_index[service]}_t{fault_index[fault]}" for fault in types)
            if not labels:
                labels = (f"__label__n{node_index[service]}_normal",)
            groups[labels].append(text)
    if not groups:
        raise ValueError("No training events for fastText")
    train_path = directory / "fasttext_train.txt"
    augmented_path = directory / "fasttext_augmented.txt"

    def write_grouped(path, grouped):
        with path.open("w", encoding="utf-8") as handle:
            for labels, items in sorted(grouped.items()):
                for text in items:
                    handle.write(text + "\t" + " ".join(labels) + "\n")

    write_grouped(train_path, groups)
    kwargs = dict(dim=dimensions, minCount=1, minn=0, maxn=0, epoch=5,
                  thread=1, bucket=50000, verbose=0,
                  loss="ova" if protocol == "multilabel" else "softmax")
    print(f"FASTTEXT initial groups={len(groups)}", flush=True)
    initial = fasttext.train_supervised(str(train_path), **kwargs)
    neighbors = {}
    rng = random.Random(0)
    augmented = {}
    for labels, items in groups.items():
        expanded = list(items)
        while len(expanded) < 1000:
            words = rng.choice(items).split()
            index = rng.randrange(len(words))
            word = words[index]
            if word not in neighbors:
                nearest = initial.get_nearest_neighbors(word, k=1)
                neighbors[word] = nearest[0][1] if nearest else word
            words[index] = neighbors[word]
            expanded.append(" ".join(words))
        augmented[labels] = expanded
    write_grouped(augmented_path, augmented)
    print(f"FASTTEXT augmented lines={sum(map(len, augmented.values()))}", flush=True)
    model = fasttext.train_supervised(str(augmented_path), **kwargs)
    model.save_model(str(directory / "fasttext.bin"))
    train_texts = [texts[case.sample_id][node] for case in train_cases for node in nodes]
    vectorizer = TfidfVectorizer(lowercase=False, token_pattern=r"(?u)\b\S\S+")
    vectorizer.fit(train_texts)
    words = vectorizer.get_feature_names_out()
    word_vectors = np.array([model.get_word_vector(word) for word in words], dtype=np.float32)
    embeddings = {}
    for sid, by_node in texts.items():
        matrix = vectorizer.transform([by_node[node] for node in nodes])
        embeddings[sid] = np.asarray(matrix @ word_vectors, dtype=np.float32)
    np.savez_compressed(directory / "sentence_embeddings.npz", **embeddings)
    (directory / "tfidf.json").write_text(json.dumps({"vocabulary": list(words), "idf": vectorizer.idf_.tolist()}), encoding="utf-8")
    return embeddings, fault_types, {"fasttext_training_groups": len(groups), "tfidf_vocabulary": len(words),
                                      "fasttext_augmented_lines": sum(map(len, augmented.values()))}


def fit_models(embeddings, train_cases, nodes, fault_types, topology, directory, protocol, epochs):
    import dgl
    import torch
    import torch.nn.functional as functional
    from models.layers import TAGClassifier
    torch.manual_seed(2)
    node_index = {node: index for index, node in enumerate(nodes)}
    fault_index = {fault: index for index, fault in enumerate(fault_types)}
    graph = dgl.graph(([node_index[a] for a, b in topology], [node_index[b] for a, b in topology]),
                      num_nodes=len(nodes))
    isolated = (graph.in_degrees() == 0).nonzero().flatten()
    graph.add_edges(isolated, isolated)
    graphs = dgl.batch([graph for _ in train_cases])
    features = torch.tensor(__import__("numpy").concatenate([embeddings[case.sample_id] for case in train_cases]))
    if protocol == "multilabel":
        service_labels = torch.zeros(len(train_cases), len(nodes))
        anomaly_labels = torch.zeros(len(train_cases), len(fault_types))
        for index, case in enumerate(train_cases):
            service_labels[index, [node_index[s] for s in case.root_services]] = 1
            anomaly_labels[index, [fault_index[f] for f in case.fault_types]] = 1
        loss_function = functional.binary_cross_entropy_with_logits
    else:
        service_labels = torch.tensor([node_index[case.root_services[0]] for case in train_cases])
        anomaly_labels = torch.tensor([fault_index[case.fault_types[0]] for case in train_cases])
        loss_function = functional.cross_entropy
    service_model = TAGClassifier(100, (100 + len(nodes)) * 2 // 3, len(nodes))
    anomaly_model = TAGClassifier(100, (100 + len(fault_types)) * 2 // 3, len(fault_types))
    opt_service = torch.optim.Adam(service_model.parameters(), lr=0.001, weight_decay=0.0001)
    opt_anomaly = torch.optim.Adam(anomaly_model.parameters(), lr=0.001, weight_decay=0.0001)
    losses = []
    started = time.monotonic()
    for epoch in range(epochs):
        opt_service.zero_grad()
        opt_anomaly.zero_grad()
        service_logits = service_model(graphs, features)
        anomaly_logits = anomaly_model(graphs, features)
        loss = 0.5 * loss_function(service_logits, service_labels) + 0.5 * loss_function(anomaly_logits, anomaly_labels)
        if not torch.isfinite(loss):
            raise ValueError("Non-finite DiagFusion training loss")
        loss.backward()
        opt_service.step()
        opt_anomaly.step()
        losses.append(float(loss.detach()))
        if epoch % 100 == 0:
            print(f"TRAIN epoch={epoch + 1} loss={losses[-1]:.6f} seconds={time.monotonic() - started:.1f}", flush=True)
        if len(losses) > 10 and abs(losses[-10] - losses[-1]) < 0.0001:
            break
    torch.save({"service": service_model.state_dict(), "anomaly": anomaly_model.state_dict(),
                "nodes": nodes, "fault_types": fault_types, "protocol": protocol}, directory / "models.pt")
    (directory / "training_loss.json").write_text(json.dumps(losses), encoding="utf-8")
    service_model.eval()
    return service_model, graph, {"epochs": len(losses), "final_loss": losses[-1],
                                  "training_seconds": time.monotonic() - started}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--protocol", required=True, choices=["multilabel", "single-root"])
    parser.add_argument("--output", type=Path, default=OUT)
    parser.add_argument("--fold", type=int, choices=range(4))
    parser.add_argument("--epochs", type=int, default=6000)
    parser.add_argument("--timing-only", action="store_true",
                        help="Train a timing pilot in a separate directory; do not evaluate test cases")
    args = parser.parse_args()
    if args.epochs < 1:
        parser.error("--epochs must be positive")
    if args.timing_only and args.fold is None:
        parser.error("--timing-only requires one --fold")
    import numpy as np
    import torch
    torch.set_num_threads(1)
    torch.set_num_interop_threads(1)
    from mrcbench_common import discover_cases, score_ranking, summarize, summarize_by_group, write_json, write_csv
    from prepare_rmrs_diagfusion_events import DATA
    cases = discover_cases(DATA, min_roots=1)
    features = {case.sample_id: json.loads((args.output / "diagfusion_events" / (case.sample_id + ".json")).read_text())
                for case in cases}
    if any(feature.get("schema") != "rmrs-diagfusion-events-v2" for feature in features.values()):
        raise ValueError("Regenerate the event cache with the current converter")
    features = {sid: normalize_feature_entities(feature) for sid, feature in features.items()}
    nodes = sorted({node for feature in features.values() for node in feature["services"]} | {"host", "mysql"})
    method = "diagfusion_multilabel" if args.protocol == "multilabel" else "diagfusion_single_root_train"
    for fold in ([args.fold] if args.fold is not None else range(4)):
        directory = args.output / (f"diagfusion_timing/F{fold}/{method}" if args.timing_only else f"fold_runs/F{fold}/{method}")
        directory.mkdir(parents=True, exist_ok=True)
        if (directory / "summary.json").exists():
            previous = json.loads((directory / "protocol.json").read_text())
            if previous["training_protocol"] != args.protocol or previous["max_epochs"] != args.epochs:
                raise ValueError("Completed fold uses a different training configuration; choose a new output directory")
            if previous.get("entity_aliases") != {"recommendation-agent": "rec-agent"}:
                raise ValueError("Completed fold predates entity-alias correction; archive it before rerunning")
            print(f"CACHED F{fold} {method}", flush=True)
            continue
        started = time.monotonic()
        test_ids = set(json.loads((ROOT / f"outputs/rootmosaic_eval/rm_rs_20261001/F{fold}/test_sample_ids.json").read_text()))
        train = [case for case in cases if case.sample_id not in test_ids and
                 (args.protocol == "multilabel" or (case.root_count == 1 and len(case.fault_types) == 1))]
        test = [case for case in cases if case.sample_id in test_ids]
        train_ids = {case.sample_id for case in train}
        if not train:
            raise ValueError("Empty training partition")
        if any(service not in nodes for case in train for service in case.root_services):
            raise ValueError("Training label missing from observed entity registry")
        topology = sorted({tuple(edge) for sid in train_ids for edge in features[sid]["topology"]})
        print(f"PREPARE F{fold} train={len(train)} test={len(test)} threads=1", flush=True)
        texts, templates = sentences(features, train_ids, nodes)
        print(f"F{fold} train={len(train)} test={len(test)} nodes={len(nodes)} templates={templates}", flush=True)
        embeddings, fault_types, embedding_info = fit_embeddings(texts, train, nodes, directory, args.protocol)
        preparation_seconds = time.monotonic() - started
        model, graph, training_info = fit_models(embeddings, train, nodes, fault_types, topology, directory, args.protocol, args.epochs)
        if args.timing_only:
            write_json(directory / "timing.json", {
                "purpose": "runtime pilot, not benchmark results", "fold": fold,
                "protocol": args.protocol, "train_count": len(train), "nodes": len(nodes),
                "preparation_seconds": preparation_seconds,
                "training_ids": sorted(train_ids), "held_out_ids": sorted(test_ids),
                "held_out_predictions_evaluated": False,
                **embedding_info, **training_info,
            })
            print(f"TIMING COMPLETE preparation={preparation_seconds:.1f} training={training_info['training_seconds']:.1f} epochs={training_info['epochs']}", flush=True)
            continue
        rows, predictions = [], []
        with torch.no_grad():
            for case in test:
                logits = model(graph, torch.tensor(embeddings[case.sample_id]))[0]
                scores = torch.sigmoid(logits) if args.protocol == "multilabel" else torch.softmax(logits, dim=0)
                order = torch.argsort(scores, descending=True).tolist()
                ranking = [nodes[index] for index in order]
                predictions.append({"sample_id": case.sample_id, "truth_services": list(case.root_services),
                                    "ranking": [{"candidate": nodes[i], "score": float(scores[i])} for i in order],
                                    "error": ""})
                rows.append({"method": method, "sample_id": case.sample_id, "root_count": case.root_count,
                             "truth_services": "|".join(case.root_services), "pred_services": "|".join(ranking[:5]),
                             "answer_type": case.answer_type, "fault_category": case.category,
                             "composition_type": case.composition, "interaction_pattern": case.interaction,
                             "path_relation": case.path_relation, "error": "",
                             **score_ranking(ranking, case.root_services, [1, 3, 5])})
        trained_services = {service for case in train for service in case.root_services}
        write_json(directory / "protocol.json", {
            "method": method, "training_protocol": args.protocol, "original_network": "DiagFusion TAGClassifier dual task",
            "adapted_loss": args.protocol == "multilabel", "threads": 1, "fold_parallelism": 1,
            "training_ids": sorted(train_ids), "test_ids": sorted(test_ids),
            "training_root_services": sorted(trained_services),
            "unseen_test_root_services": sorted({service for case in test for service in case.root_services} - trained_services),
            "embedding_fit_scope": "training partition only", "log_templates": templates,
            "log_sampling": "up to 20 occurrences per template per service; seed 2",
            "topology_scope": "training telemetry only, zero-indegree self-loops",
            "entity_registry": "observed service names plus host and mysql; no held-out root labels",
            "entity_aliases": {"recommendation-agent": "rec-agent"},
            "fasttext": {"dim": 100, "epoch": 5, "augmentation_target_per_group": 1000, "thread": 1},
            "early_stop": "upstream training-loss rule: difference over 10 epochs < 0.0001",
            "max_epochs": args.epochs, **embedding_info, **training_info,
            "elapsed_sec": time.monotonic() - started,
        })
        write_csv(directory / "per_case.csv", rows)
        write_json(directory / "predictions.json", predictions)
        write_json(directory / "summary.json", {"method": method, "summary": summarize(rows, [1, 3, 5]),
                   "summary_by_root_count": summarize_by_group(rows, "root_count", [1, 3, 5])})
        print(f"COMPLETE F{fold} cases={len(rows)} seconds={time.monotonic() - started:.1f}", flush=True)


if __name__ == "__main__":
    main()
