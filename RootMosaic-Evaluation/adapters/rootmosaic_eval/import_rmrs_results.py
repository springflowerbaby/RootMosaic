from __future__ import annotations

from pathlib import Path
from typing import Any

from .io_utils import read_json, sha256_file, write_csv, write_json
from .method_identity import validate_method_identity


EXPECTED_METHOD_COUNT = 12


def _rows(payload: dict[str, Any], key: str) -> list[dict[str, Any]]:
    value = payload.get(key)
    if not isinstance(value, list) or not all(isinstance(row, dict) for row in value):
        raise ValueError(f"Expected {key!r} to be a list of objects")
    return value


def import_rmrs_results(source_json: Path, output_dir: Path) -> dict[str, Any]:
    """Import the transferred all-method RM-RS report tables.

    This preserves the reported fold aggregates and RQ4 Top-3 transition results.
    It deliberately does not present aggregate rows as per-case ranked predictions.
    """

    payload = read_json(source_json)
    if not isinstance(payload, dict):
        raise ValueError("RM-RS result package must be a JSON object")

    health = _rows(payload, "health")
    methods = sorted({str(row.get("method", "")).strip() for row in health if row.get("method")})
    if len(methods) != EXPECTED_METHOD_COUNT:
        raise ValueError(
            f"Expected {EXPECTED_METHOD_COUNT} RM-RS methods, found {len(methods)}: {methods}"
        )

    rq1_final = [row for row in _rows(payload, "rq1_final") if row.get("dataset") == "MR2"]
    rq4_final = [row for row in _rows(payload, "rq4_final") if row.get("dataset") == "MR2"]
    tables = {
        "method_health.csv": health,
        "rq1_overall.csv": rq1_final,
        "rq1_scopes.csv": _rows(payload, "rq1_mr2_scopes"),
        "rq2_by_method.csv": _rows(payload, "rq2_mr2_by_method"),
        "rq3_by_method.csv": _rows(payload, "rq3_mr2_by_method"),
        "rq4_overall.csv": rq4_final,
        "rq4_breakdown.csv": _rows(payload, "rq4_mr2_breakdown"),
        "rq4_per_fold.csv": _rows(payload, "rq4_mr2_per_fold"),
    }

    for filename, rows in tables.items():
        for row in rows:
            validate_method_identity(str(row.get("method") or ""), row)
        present = {str(row.get("method", "")).strip() for row in rows if row.get("method")}
        if present != set(methods):
            missing = sorted(set(methods) - present)
            extra = sorted(present - set(methods))
            raise ValueError(f"{filename} method coverage mismatch: missing={missing}, extra={extra}")
        write_csv(output_dir / filename, rows)

    audit = {
        "schema": "rootmosaic.reported-results-import.v1",
        "dataset": "RM-RS",
        "source_json": str(source_json.resolve()),
        "source_sha256": sha256_file(source_json),
        "methods": methods,
        "method_count": len(methods),
        "all_reported_methods_present": True,
        "table_rows": {name: len(rows) for name, rows in tables.items()},
        "artifact_capabilities": {
            "reproduce_reported_rq1_rq4_tables": True,
            "inspect_method_level_fold_aggregates": True,
            "inspect_rq4_top3_transition_aggregates": True,
            "recompute_metrics_from_complete_per_case_rankings": False,
        },
        "interpretation": (
            "This import contains all 12 baselines' reported aggregate results. "
            "Complete ordered per-case predictions are a separate artifact required "
            "for independent canonical-label re-evaluation."
        ),
    }
    write_json(output_dir / "import_audit.json", audit)
    return audit
