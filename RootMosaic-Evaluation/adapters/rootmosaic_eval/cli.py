from __future__ import annotations

import argparse
import json
from pathlib import Path

from .audit_rq4 import audit_rmrs_rq4, audit_rmtt_rq4
from .evaluator import evaluate
from .import_rmrs_results import import_rmrs_results
from .prepare_rmrs import prepare_rmrs
from .prepare_rmtt import prepare_rmtt


def _k_values(value: str) -> list[int]:
    return [int(part.strip()) for part in value.split(",") if part.strip()]


def _prediction_specs(values: list[str]) -> dict[str, Path]:
    result: dict[str, Path] = {}
    for value in values:
        if "=" not in value:
            raise ValueError(f"Prediction must use METHOD=PATH syntax: {value}")
        method, path = value.split("=", 1)
        method = method.strip().lower()
        if not method or method in result:
            raise ValueError(f"Missing or duplicate prediction method: {method!r}")
        result[method] = Path(path)
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description="RootMosaic canonical-entity evaluator")
    subparsers = parser.add_subparsers(dest="command", required=True)

    prepare = subparsers.add_parser(
        "prepare-rmtt", help="Export frozen RM-TT truth, folds, and official predictions"
    )
    prepare.add_argument("--canonical-csv", type=Path, required=True)
    prepare.add_argument("--source-folds", type=Path, required=True)
    prepare.add_argument("--fold-runs-root", type=Path, required=True)
    prepare.add_argument("--rq4-observations", type=Path, default=None)
    prepare.add_argument("--output-dir", type=Path, required=True)

    prepare_rs = subparsers.add_parser(
        "prepare-rmrs", help="Export frozen RM-RS truth, folds, predictions, and RQ4 audit"
    )
    prepare_rs.add_argument("--canonical-csv", type=Path, required=True)
    prepare_rs.add_argument("--fold-source", type=Path, required=True)
    prepare_rs.add_argument(
        "--prediction", action="append", default=[], metavar="METHOD=PATH"
    )
    prepare_rs.add_argument("--rq4-pair-catalog", type=Path, required=True)
    prepare_rs.add_argument("--dataset-root", type=Path, required=True)
    prepare_rs.add_argument("--output-dir", type=Path, required=True)

    import_rs = subparsers.add_parser(
        "import-rmrs-results", help="Import all-method RM-RS reported result tables"
    )
    import_rs.add_argument("--source-json", type=Path, required=True)
    import_rs.add_argument("--output-dir", type=Path, required=True)

    audit_rq4 = subparsers.add_parser(
        "audit-rmtt-rq4", help="Audit RM-TT RQ4 pair comparability from sample manifests"
    )
    audit_rq4.add_argument("--pair-manifest", type=Path, required=True)
    audit_rq4.add_argument("--dataset-root", type=Path, required=True)
    audit_rq4.add_argument("--output-dir", type=Path, required=True)

    audit_rs_rq4 = subparsers.add_parser(
        "audit-rmrs-rq4", help="Audit RM-RS RQ4 workload comparability"
    )
    audit_rs_rq4.add_argument("--pair-manifest", type=Path, required=True)
    audit_rs_rq4.add_argument("--dataset-root", type=Path, required=True)
    audit_rs_rq4.add_argument("--output-dir", type=Path, required=True)

    run = subparsers.add_parser("evaluate", help="Evaluate standard prediction JSONL files")
    run.add_argument("--canonical-cases", type=Path, required=True)
    run.add_argument("--entity-registry", type=Path, required=True)
    run.add_argument("--fold-manifest", type=Path, required=True)
    run.add_argument("--predictions-dir", type=Path, required=True)
    run.add_argument("--rq4-pairs", type=Path, default=None)
    run.add_argument("--output-dir", type=Path, required=True)
    run.add_argument("--k", default="1,3,5")

    args = parser.parse_args()
    if args.command == "prepare-rmtt":
        payload = prepare_rmtt(
            args.canonical_csv,
            args.source_folds,
            args.fold_runs_root,
            args.output_dir,
            args.rq4_observations,
        )
    elif args.command == "prepare-rmrs":
        payload = prepare_rmrs(
            args.canonical_csv,
            args.fold_source,
            _prediction_specs(args.prediction),
            args.rq4_pair_catalog,
            args.dataset_root,
            args.output_dir,
        )
    elif args.command == "import-rmrs-results":
        payload = import_rmrs_results(args.source_json, args.output_dir)
    elif args.command == "audit-rmtt-rq4":
        payload = audit_rmtt_rq4(
            args.pair_manifest, args.dataset_root, args.output_dir
        )
    elif args.command == "audit-rmrs-rq4":
        payload = audit_rmrs_rq4(
            args.pair_manifest, args.dataset_root, args.output_dir
        )
    else:
        payload = evaluate(
            args.canonical_cases,
            args.entity_registry,
            args.fold_manifest,
            args.predictions_dir,
            args.output_dir,
            _k_values(args.k),
            args.rq4_pairs,
        )
    print(json.dumps(payload, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
