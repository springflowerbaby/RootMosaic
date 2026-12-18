"""RM-TT raw telemetry -> fold-fitted Eadro features. No metric proxy modalities."""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from datetime import datetime
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from concurrent.futures import ProcessPoolExecutor
from itertools import repeat

import numpy as np
from .runner import MODALITIES, read_json, sha256

METRICS = ["request_duration_ms", "request_success", "http_status_code",
           "container_cpu_usage_cores", "container_cpu_throttled_seconds_rate",
           "container_cpu_throttled_periods_rate", "container_memory_usage_bytes",
           "container_network_receive_dropped_rate", "container_network_transmit_dropped_rate"]
LENGTH, BIN_SECONDS, DURATION, EVENT_NUM = 60, 5, 300, 65


def stamp(value):
    return datetime.fromisoformat(re.sub(r'(\.\d{6})\d+', r'\1', value).replace('Z', '+00:00')).timestamp()


def write_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding='utf-8')


def artifact(path):
    return dict(path=str(path.resolve()), sha256=sha256(path))


def normalize_log(message):
    # Remove container/application clock fields, retain severity/logger and message.
    message = re.sub(r'^\d{4}-\d\d-\d\d[ T]\d\d:\d\d:\d\d[.,]\d+\s*', '', message)
    if message.startswith('{'):
        try:
            record = json.loads(message)
            if 'msg' in record:
                message = ' '.join(str(record.get(k, '')) for k in ['s', 'c', 'id', 'msg', 'attr'])
        except ValueError:
            pass
    message = re.sub(r'\b[0-9a-fA-F]{8,}\b', '<HEX>', message)
    message = re.sub(r'\b\d+(?:\.\d+)*\b', '<NUM>', message)
    return message.strip()


def extract_case(root, row, entities, output):
    case_dir = root / row['relative_path']
    sid = row['sample_id']
    cache_path = output / 'raw_cache' / (sid + '.json.gz')
    if cache_path.exists():
        with gzip.open(cache_path, 'rt', encoding='utf-8') as handle:
            return json.load(handle)
    idx = {name: i for i, name in enumerate(entities)}
    midx = {name: i for i, name in enumerate(METRICS)}
    meta_path = case_dir / 'metadata.json'
    stage = read_json(meta_path)['observation_stages']['during_fault']
    start, end = stamp(stage['window_start_at']), stamp(stage['window_end_at'])
    if end - start < DURATION - 1:
        raise ValueError(f'{sid}: observed window shorter than 299 seconds')
    counts = np.zeros((len(entities), LENGTH, len(METRICS)), dtype=np.int32)
    sums = np.zeros(counts.shape, dtype=np.float64)
    trace_count = np.zeros((len(entities), LENGTH, 1), dtype=np.int32)
    trace_sum = np.zeros(trace_count.shape, dtype=np.float64)
    metric_path = case_dir / 'raw/metrics/metrics_v2.jsonl'
    digest = hashlib.sha256()
    metrics_seen = Counter()
    with metric_path.open('rb') as handle:
        for raw in handle:
            digest.update(raw)
            # Collector uses compact JSON; fallback JSON parsing below is independent of field order.
            if b'during_fault' not in raw:
                continue
            if not any(name.encode() in raw for name in METRICS):
                continue
            item = json.loads(raw)
            if item.get('stage') != 'during_fault' or item.get('metric') not in midx:
                continue
            service = item.get('service') or (item.get('labels') or {}).get('service')
            if service not in idx:
                continue
            ts = stamp(item['timestamp']) - start
            if not 0 <= ts < DURATION:
                continue
            try:
                value = float(item['value'])
            except (TypeError, ValueError, KeyError):
                continue
            if not np.isfinite(value):
                continue
            n, t, m = idx[service], int(ts // BIN_SECONDS), midx[item['metric']]
            counts[n, t, m] += 1
            sums[n, t, m] += value
            metrics_seen[item['metric']] += 1
    metric_artifact = dict(path=str(metric_path.resolve()), sha256=digest.hexdigest())
    trace_path = case_dir / 'raw/traces/during_fault_traces.jsonl'
    seen_spans = set()
    with trace_path.open(encoding='utf-8-sig') as handle:
        for raw in handle:
            if not raw.strip():
                continue
            item = json.loads(raw)
            service = item.get('service')
            key = (item.get('trace_id'), item.get('span_id'))
            if service not in idx or key in seen_spans:
                continue
            seen_spans.add(key)
            ts = stamp(item.get('start_time') or item['timestamp']) - start
            if not 0 <= ts < DURATION:
                continue
            value = float(item['duration_ms'])
            if not np.isfinite(value) or value < 0:
                continue
            n, t = idx[service], int(ts // BIN_SECONDS)
            trace_sum[n, t, 0] += value
            trace_count[n, t, 0] += 1
    log_manifest = case_dir / 'raw/logs/manifest.json'
    log_sources, events, log_stats = [], [], Counter()
    observed_log_nodes = set()
    for item in read_json(log_manifest)['files']:
        if item.get('stage') != 'during_fault' or item.get('service') not in idx:
            continue
        path = case_dir / item['artifact']
        if not path.exists():
            raise FileNotFoundError(f'Manifest-listed log file missing: {path}')
        log_sources.append(artifact(path))
        n = idx[item['service']]
        observed_log_nodes.add(n)
        with path.open(encoding='utf-8-sig', errors='replace') as handle:
            for line in handle:
                log_stats['lines'] += 1
                parts = line.strip().split(' ', 1)
                try:
                    ts = stamp(parts[0]) - start
                except (ValueError, IndexError):
                    log_stats['untimestamped_lines'] += 1
                    continue
                if not 0 <= ts < DURATION or len(parts) != 2:
                    log_stats['outside_window_or_empty'] += 1
                    continue
                text = normalize_log(parts[1])
                if text:
                    events.append([n, ts, text])
                    log_stats['events'] += 1
    if not counts.any() or not trace_count.any() or not events:
        raise ValueError(f'{sid}: an entire modality has no usable observations; refusing synthetic replacement')
    metric_data = np.divide(sums, counts, out=np.full(sums.shape, np.nan), where=counts > 0)
    traces = np.divide(trace_sum, trace_count, out=np.full(trace_sum.shape, np.nan), where=trace_count > 0)
    tensor_path = output / 'raw_cache' / (sid + '.npz')
    tensor_path.parent.mkdir(parents=True, exist_ok=True)
    np.savez_compressed(tensor_path, metrics=metric_data, traces=traces)
    record = dict(sample_id=sid, scenario_id=row['slot_id'], truth_entities=row.get('unique_root_causes') or [],
                  tensor_path=str(tensor_path.resolve()), events=events,
                  sources=dict(metrics=[metric_artifact], traces=[artifact(trace_path)], logs=log_sources),
                  audit=dict(start_utc=stage['window_start_at'], duration_seconds=DURATION,
                             metric_observations=dict(metrics_seen), trace_spans=int(trace_count.sum()),
                             trace_nodes=[entities[i] for i in range(len(entities)) if trace_count[i].any()],
                             missing_log_files_for_nodes=[entities[i] for i in range(len(entities)) if i not in observed_log_nodes],
                             log_stats=dict(log_stats)),
                  metadata=artifact(meta_path), log_manifest=artifact(log_manifest))
    with gzip.open(cache_path, 'wt', encoding='utf-8') as handle:
        json.dump(record, handle, ensure_ascii=False)
    return record


def fitted_scaler(records, key):
    values = []
    for record in records:
        with np.load(record['tensor_path']) as data:
            values.append(data[key])
    stacked = np.stack(values)
    mask = np.isfinite(stacked)
    count = mask.sum(axis=(0, 2))
    total = np.where(mask, stacked, 0).sum(axis=(0, 2))
    mean = np.divide(total, count, out=np.zeros_like(total), where=count > 0)
    centered = np.where(mask, stacked - mean[None, :, None, :], 0)
    var = np.divide((centered ** 2).sum(axis=(0, 2)), count, out=np.zeros_like(total), where=count > 0)
    scale = np.sqrt(var)
    scale[scale < 1e-8] = 1.
    return mean, scale, count


def prepare_fold(fold, records, entities, topology, args):
    from drain3 import TemplateMiner
    from drain3.template_miner_config import TemplateMinerConfig
    test_ids = set(fold['test_sample_ids'])
    train = [r for r in records if r['sample_id'] not in test_ids]
    test = [r for r in records if r['sample_id'] in test_ids]
    fitting = [r for r in train if len(r['truth_entities']) <= 1]
    out = args.output_dir / str(fold['fold'])
    out.mkdir(parents=True, exist_ok=True)
    config = TemplateMinerConfig()
    config.drain_sim_th = .4
    config.drain_depth = 4
    miner = TemplateMiner(config=config)
    for record in fitting:
        for _, _, message in record['events']:
            miner.add_log_message(message)
    clusters = sorted(miner.drain.clusters, key=lambda c: (-c.size, c.cluster_id))[:EVENT_NUM-1]
    mapping = {c.cluster_id: i+1 for i, c in enumerate(clusters)}
    lookup = {}
    def event_id(message):
        if message not in lookup:
            matched = miner.match(message)
            lookup[message] = mapping.get(matched.cluster_id, 0) if matched else 0
        return lookup[message]
    scalers = {key: fitted_scaler(fitting, key) for key in ['metrics', 'traces']}
    prep_artifact = out / 'preprocessing.json'
    write_json(prep_artifact, dict(fit_sample_ids=[r['sample_id'] for r in fitting],
                                  fit_policy='single_root_only', parser='Drain3 0.9.11',
                                  drain_sim_th=.4, drain_depth=4, max_retained_templates=EVENT_NUM-1,
                                  templates={str(mapping[c.cluster_id]): c.get_template() for c in clusters},
                                  unknown_template_id=0, metrics=METRICS, grid_seconds=BIN_SECONDS,
                                  duration_seconds=DURATION, window='first 300s of declared during_fault stage',
                                  missing_bins='training-mean imputation (zero after normalization)',
                                  scalers={key: dict(mean=v[0].tolist(), scale=v[1].tolist(), observed_count=v[2].tolist()) for key,v in scalers.items()},
                                  hawkes=dict(implementation='tick 0.7.0.1 HawkesADM4', decay=3, baseline_start=.2,
                                              max_iter=50, em_max_iter=30, C=1000, lasso_nuclear_ratio=.5,
                                              timestamps='relative seconds; no artificial events', empty_streams='zero baseline')))
    jobs = []
    for record in records:
        events = [[n, event_id(message), ts] for n, ts, message in record['events']]
        jobs.append(dict(sample_id=record['sample_id'], events=events,
                         output=str((out / (record['sample_id'] + '.hawkes.npy')).resolve())))
    job_file = out / 'hawkes_jobs.json'
    write_json(job_file, dict(node_num=len(entities), event_num=EVENT_NUM, duration=DURATION, jobs=jobs))
    env = dict(os.environ)
    env['PYTHONPATH'] = str(args.hawkes_deps.resolve())
    subprocess.run([str(args.hawkes_python), str(Path(__file__).with_name('hawkes_worker.py')), '--jobs', str(job_file)], env=env, check=True)
    prepared = {}
    for record in records:
        tensors = {}
        with np.load(record['tensor_path']) as raw:
            for key, (mean, scale, _) in scalers.items():
                values = (raw[key] - mean[:, None, :]) / scale[:, None, :]
                tensors[key] = np.where(np.isfinite(values), values, 0).astype(np.float32)
        tensors['logs'] = np.load(out / (record['sample_id'] + '.hawkes.npy')).astype(np.float32)
        path = out / (record['sample_id'] + '.npz')
        np.savez_compressed(path, **tensors)
        prepared[record['sample_id']] = dict(sample_id=record['sample_id'], scenario_id=record['scenario_id'],
                                            truth_entities=record['truth_entities'], features=artifact(path))
    entity_idx = {name: i for i, name in enumerate(entities)}
    # Published deployment dependencies; no invented business-call edges.
    edges = [(entity_idx[c['name']], entity_idx[c['dependency']]) for c in topology['components']
             if c.get('dependency') in entity_idx and c['name'] in entity_idx]
    sources = {key: [a for record in records for a in record['sources'][key]] for key in MODALITIES}
    return dict(fold=str(fold['fold']), train=[prepared[r['sample_id']] for r in train],
                test=[prepared[r['sample_id']] for r in test],
                edges=[[e[0] for e in edges], [e[1] for e in edges]],
                graph_source='declared_system_topology', graph_artifact=artifact(args.topology),
                source_artifacts=sources,
                preprocessing=dict(log_encoder='HawkesADM4', trace_feature='span_latency',
                                   fit_policy='single_root_only', fit_sample_ids=[r['sample_id'] for r in fitting], artifact=artifact(prep_artifact)))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--dataset-root', type=Path, required=True)
    p.add_argument('--fold-manifest', type=Path, required=True)
    p.add_argument('--entity-registry', type=Path, required=True)
    p.add_argument('--topology', type=Path, required=True)
    p.add_argument('--output-dir', type=Path, required=True)
    p.add_argument('--hawkes-python', type=Path, required=True)
    p.add_argument('--hawkes-deps', type=Path, required=True)
    p.add_argument('--extract-only', action='store_true')
    p.add_argument('--workers', type=int, default=4)
    args = p.parse_args()
    args.output_dir.mkdir(parents=True, exist_ok=True)
    entities = [r['entity_id'] for r in read_json(args.entity_registry)['entities']]
    rows = [json.loads(s) for s in (args.dataset_root / 'index.jsonl').read_text(encoding='utf-8-sig').splitlines() if s.strip()]
    rows = [r for r in rows if r.get('system') == 'trainticket']
    folds = read_json(args.fold_manifest)
    expected = {s for f in folds['folds'] for s in f['test_sample_ids']}
    if {r['sample_id'] for r in rows if r['root_count'] > 0} != expected:
        raise ValueError('Dataset fault cases differ from frozen test union')
    signature = dict(extractor_sha256=sha256(Path(__file__)), index_sha256=sha256(args.dataset_root/'index.jsonl'),
                     fold_sha256=sha256(args.fold_manifest), registry_sha256=sha256(args.entity_registry),
                     topology_sha256=sha256(args.topology), hawkes_worker_sha256=sha256(Path(__file__).with_name('hawkes_worker.py')))
    signature_path = args.output_dir / 'preparation_signature.json'
    if signature_path.exists() and read_json(signature_path) != signature:
        raise ValueError('Preparation code/data changed; use a new output directory, not stale caches')
    write_json(signature_path, signature)
    records = []
    with ProcessPoolExecutor(max_workers=args.workers) as pool:
        extracted = pool.map(extract_case, repeat(args.dataset_root), rows, repeat(entities), repeat(args.output_dir))
        for i, record in enumerate(extracted):
            records.append(record)
            print(f"raw {i+1}/{len(rows)} {record['sample_id']} spans={record['audit']['trace_spans']} log_events={record['audit']['log_stats'].get('events',0)}", flush=True)
            write_json(args.output_dir/'status.json', dict(stage='raw_extraction', completed=i+1, total=len(rows)))
    write_json(args.output_dir/'telemetry_audit.json', {r['sample_id']: r['audit'] for r in records})
    if args.extract_only:
        return
    prepared_folds = []
    topology = read_json(args.topology)
    for fold in folds['folds']:
        print(f"Preparing {fold['fold']}", flush=True)
        prepared_folds.append(prepare_fold(fold, records, entities, topology, args))
        write_json(args.output_dir/'status.json', dict(stage='fold_features', completed=len(prepared_folds), total=len(folds['folds'])))
    manifest = dict(schema_version='rootmosaic-eadro-input.v1', dataset='RM-TT',
                    fold_manifest_sha256=sha256(args.fold_manifest), entities=entities,
                    candidate_source='frozen_entity_registry', entity_registry=artifact(args.entity_registry),
                    length=LENGTH, metric_num=len(METRICS), event_num=EVENT_NUM, modalities=MODALITIES,
                    folds=prepared_folds)
    write_json(args.output_dir/'input_manifest.json', manifest)
    write_json(args.output_dir/'status.json', dict(stage='features_complete', samples=len(records), folds=len(prepared_folds)))


if __name__ == '__main__':
    main()
