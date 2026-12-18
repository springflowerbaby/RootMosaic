from __future__ import annotations

import math
from typing import Iterable


CORE_METRICS = [
    "Hit@1",
    "Hit@3",
    "Hit@5",
    "Recall@R",
    "FullHit@R",
    "FullHit@5",
    "NDCG@R",
    "NDCG@5",
]


def _dcg(ranking: list[str], truth: set[str], k: int) -> float:
    return sum(
        (1.0 if entity in truth else 0.0) / math.log2(rank + 1)
        for rank, entity in enumerate(ranking[:k], start=1)
    )


def _idcg(root_count: int, k: int) -> float:
    return sum(1.0 / math.log2(rank + 1) for rank in range(1, min(root_count, k) + 1))


def _score_at_k(ranking: list[str], truth: set[str], k: int) -> dict[str, float]:
    prefix = ranking[:k]
    hits = len(set(prefix).intersection(truth))
    denominator = _idcg(len(truth), k)
    return {
        "Hit": float(hits > 0),
        "Recall": hits / len(truth),
        "FullHit": float(truth.issubset(prefix)),
        "NDCG": _dcg(ranking, truth, k) / denominator if denominator else 0.0,
    }


def score_ranking(
    ranking: Iterable[str], truth_entities: Iterable[str], k_values: Iterable[int] = (1, 3, 5)
) -> dict[str, float]:
    ranked = list(dict.fromkeys(str(item) for item in ranking if str(item)))
    truth = set(str(item) for item in truth_entities if str(item))
    if not truth:
        raise ValueError("A benchmark case must contain at least one truth entity")

    result: dict[str, float] = {}
    for k in k_values:
        scores = _score_at_k(ranked, truth, int(k))
        for metric, value in scores.items():
            result[f"{metric}@{int(k)}"] = value

    root_budget = len(truth)
    root_scores = _score_at_k(ranked, truth, root_budget)
    result["Recall@R"] = root_scores["Recall"]
    result["FullHit@R"] = float(set(ranked[:root_budget]) == truth)
    result["NDCG@R"] = root_scores["NDCG"]
    return result


def paired_detection_metrics(pairs: Iterable[tuple[float, float]]) -> dict[str, float]:
    values = [(float(single), float(multi)) for single, multi in pairs]
    if not values:
        return {
            "Q": 0,
            "SingleDetect@3": math.nan,
            "MultiDetect@3": math.nan,
            "DetectionLoss@3": math.nan,
            "DetectionGain@3": math.nan,
            "PairedDrop@3": math.nan,
            "MaskingRate@3": math.nan,
            "EnhancementRate@3": math.nan,
        }
    q = len(values)
    single = sum(item[0] for item in values) / q
    multi = sum(item[1] for item in values) / q
    loss = sum(s * (1.0 - m) for s, m in values) / q
    gain = sum((1.0 - s) * m for s, m in values) / q
    detectable = [item for item in values if item[0] == 1.0]
    undetectable = [item for item in values if item[0] == 0.0]
    masking = (
        sum(s * (1.0 - m) for s, m in detectable) / len(detectable)
        if detectable
        else math.nan
    )
    enhancement = (
        sum((1.0 - s) * m for s, m in undetectable) / len(undetectable)
        if undetectable
        else math.nan
    )
    return {
        "Q": q,
        "SingleDetect@3": single,
        "MultiDetect@3": multi,
        "DetectionLoss@3": loss,
        "DetectionGain@3": gain,
        "PairedDrop@3": single - multi,
        "MaskingRate@3": masking,
        "EnhancementRate@3": enhancement,
    }

