"""Shared evaluation utilities for the RootMosaic benchmark."""

from .entities import EntityRegistry
from .metrics import CORE_METRICS, paired_detection_metrics, score_ranking

__all__ = ["CORE_METRICS", "EntityRegistry", "paired_detection_metrics", "score_ranking"]

