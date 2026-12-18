"""Reject proxy results masquerading as the Eadro baseline."""
from __future__ import annotations

import json
import re
from typing import Any

EADRO_IMPLEMENTATION = "eadro_official_patched_v1"
PROXY_NAMES = {"eadro_adapter", "multimodal_rf"}


def validate_method_identity(method: str, row: dict[str, Any]) -> dict[str, Any]:
    source = str(row.get("source_method") or row.get("method") or method).lower()
    if method not in {"eadro", "eadro_multiroot_ce"}:
        return {}
    if source in PROXY_NAMES:
        raise ValueError("Random-forest eadro_adapter results cannot be reported as Eadro; use multimodal_rf.")
    provenance = row.get("method_provenance") or {}
    if isinstance(provenance, str):
        provenance = json.loads(provenance)
    if provenance.get("implementation") != EADRO_IMPLEMENTATION:
        raise ValueError("Eadro provenance is missing or unverified. Rerun the corrected Eadro runner; do not rename legacy results.")
    required = ("model_sha256", "checkpoint_sha256", "input_manifest_sha256", "fold_manifest_sha256")
    for key in required:
        if not re.fullmatch(r"[0-9a-f]{64}", str(provenance.get(key, ""))):
            raise ValueError(f"Eadro provenance requires {key}")
    if provenance.get("modalities") != {"metrics": "observed_metrics", "traces": "observed_spans", "logs": "log_template_hawkes"}:
        raise ValueError("Eadro requires real metrics, spans and log-template Hawkes features; metric-derived proxy modalities are invalid.")
    policy = "single_root_only" if method == "eadro" else "uniform_root_ce"
    if provenance.get("label_policy") != policy:
        raise ValueError(f"{method} requires explicit label_policy={policy}")
    if provenance.get("checkpoint_selection") != "fixed_epochs_train_only":
        raise ValueError("Eadro checkpoint selection must not use test labels")
    if provenance.get("ranking_policy") != "localizer_all_entities":
        raise ValueError("Eadro must export the full localization ranking without a truth-dependent cutoff")
    return provenance
