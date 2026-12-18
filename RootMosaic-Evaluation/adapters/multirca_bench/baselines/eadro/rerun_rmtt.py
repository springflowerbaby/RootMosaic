"""Persistent RM-TT preparation -> Eadro training -> independent ranking evaluation."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
import traceback


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--output-dir', type=Path, required=True)
    parser.add_argument('--hawkes-python', type=Path, default=Path('python'))
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[3]
    os.chdir(root)
    out = args.output_dir.resolve()
    out.mkdir(parents=True, exist_ok=True)
    if (out/'pipeline_status.json').exists():
        raise FileExistsError('Existing pipeline run: use a new output directory')
    canonical = root/'outputs/rootmosaic_eval/rm_tt'
    def status(phase, **extra):
        payload = dict(phase=phase, updated_at=datetime.now(timezone.utc).isoformat(), pid=os.getpid(), **extra)
        (out/'pipeline_status.json').write_text(json.dumps(payload, indent=2), encoding='utf-8')
        print(json.dumps(payload), flush=True)
    def run(command):
        print('COMMAND '+subprocess.list2cmdline(command), flush=True)
        subprocess.run(command, check=True)
    try:
        status('preparing_real_features', samples=275, fault_samples=250, folds=4,
               training_protocol='single_root_only', epochs=50)
        run([sys.executable, '-X', 'utf8', '-m', 'multirca_bench.baselines.eadro.prepare_rmtt',
             '--dataset-root', str(root/'workspace/trainticket/datasets/k8s-v3.1-main'),
             '--fold-manifest', str(canonical/'fold_manifest.json'),
             '--entity-registry', str(canonical/'entity_registry.json'),
             '--topology', str(root/'workspace/trainticket/manifests/k8s-v3.1-contacts-topology.json'),
             '--output-dir', str(out/'features'), '--hawkes-python', str(args.hawkes_python),
             '--hawkes-deps', str(root/'.tmp/eadro-hawkes'), '--workers', '4'])
        status('validating_inputs_and_training', epochs=50, folds=4)
        run([sys.executable, '-X', 'utf8', '-m', 'multirca_bench.baselines.eadro.runner',
             '--input-manifest', str(out/'features/input_manifest.json'),
             '--fold-manifest', str(canonical/'fold_manifest.json'), '--output-dir', str(out/'model'),
             '--label-policy', 'single_root_only', '--epochs', '50', '--threads', '4', '--seed', '42'])
        status('evaluating')
        run([sys.executable, '-m', 'rootmosaic_eval.cli', 'evaluate',
             '--canonical-cases', str(canonical/'canonical_cases.jsonl'),
             '--entity-registry', str(canonical/'entity_registry.json'),
             '--fold-manifest', str(canonical/'fold_manifest.json'),
             '--predictions-dir', str(out/'model/predictions'), '--output-dir', str(out/'evaluation')])
        audit = json.loads((out/'evaluation/evaluation_audit.json').read_text())
        if not audit['sample_coverage_passed'] or not audit['entity_resolution_passed']:
            raise RuntimeError('Final prediction coverage/entity audit failed')
        status('complete', evaluated_fault_samples=250, results=str(out/'evaluation/overall.csv'),
               rq4='Not recomputed: old cross-fold pairing requires a separate comparability decision')
    except Exception as exc:
        status('failed', error=str(exc))
        traceback.print_exc()
        raise


if __name__ == '__main__':
    main()
