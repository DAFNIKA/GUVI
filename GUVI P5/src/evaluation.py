"""Model evaluation, unseen-data testing, and class imbalance monitoring."""

from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd
from sklearn.metrics import (
    accuracy_score,
    classification_report,
    confusion_matrix,
    f1_score,
)

from src.sentiment import SENTIMENT_LABELS


def rating_to_sentiment(rating: float) -> str:
    """Convert a 1-5 Google Maps star rating into a reference sentiment label."""
    if rating >= 4.0:
        return "positive"
    if rating <= 2.0:
        return "negative"
    return "neutral"


def monitor_class_imbalance(labels: list[str] | pd.Series) -> dict[str, Any]:
    """Inspect label distribution and flag class imbalance to mitigate bias."""
    series = pd.Series(list(labels), dtype="object")
    total = max(len(series), 1)
    counts = {label: int((series == label).sum()) for label in SENTIMENT_LABELS}
    non_zero = [c for c in counts.values() if c > 0]
    if len(non_zero) >= 2:
        imbalance_ratio = round(max(non_zero) / min(non_zero), 2)
    else:
        imbalance_ratio = float("inf") if non_zero else 1.0

    minority_pct = round(min(counts.values()) / total * 100.0, 1)
    is_imbalanced = imbalance_ratio >= 2.5 or minority_pct < 15.0

    if is_imbalanced:
        advisory = (
            f"Class imbalance detected (ratio {imbalance_ratio}:1, minority share {minority_pct}%). "
            "Use macro-F1 alongside accuracy and consider stratified sampling or class weighting."
        )
    else:
        advisory = (
            f"Class distribution is reasonably balanced (ratio {imbalance_ratio}:1, "
            f"minority share {minority_pct}%)."
        )

    return {
        "counts": counts,
        "percentages": {k: round(v / total * 100.0, 1) for k, v in counts.items()},
        "imbalance_ratio": imbalance_ratio,
        "minority_share_pct": minority_pct,
        "is_imbalanced": is_imbalanced,
        "advisory": advisory,
    }


def evaluate_sentiment_predictions(
    df: pd.DataFrame,
    unseen_fraction: float = 0.3,
) -> dict[str, Any]:
    """Evaluate predicted sentiment on all data and a chronological unseen holdout split."""
    if "true_sentiment" in df.columns:
        y_true = df["true_sentiment"].astype(str).str.lower().tolist()
        reference_source = "Provided ground-truth labels"
    else:
        y_true = [rating_to_sentiment(float(r)) for r in df["rating"]]
        reference_source = "Star rating proxy (4-5: positive, 3: neutral, 1-2: negative)"

    y_pred = df["sentiment"].astype(str).str.lower().tolist()
    labels = list(SENTIMENT_LABELS)

    def _compute_metrics(yt: list[str], yp: list[str]) -> dict[str, Any]:
        acc = round(float(accuracy_score(yt, yp)), 4)
        macro_f1 = round(float(f1_score(yt, yp, labels=labels, average="macro", zero_division=0)), 4)
        weighted_f1 = round(
            float(f1_score(yt, yp, labels=labels, average="weighted", zero_division=0)),
            4,
        )
        cm = confusion_matrix(yt, yp, labels=labels).tolist()
        report = classification_report(
            yt,
            yp,
            labels=labels,
            output_dict=True,
            zero_division=0,
        )
        per_class = {
            lbl: {
                "precision": round(float(report[lbl]["precision"]), 3),
                "recall": round(float(report[lbl]["recall"]), 3),
                "f1": round(float(report[lbl]["f1-score"]), 3),
                "support": int(report[lbl]["support"]),
            }
            for lbl in labels
        }
        return {
            "sample_size": len(yt),
            "accuracy": acc,
            "macro_f1": macro_f1,
            "weighted_f1": weighted_f1,
            "confusion_matrix": cm,
            "labels": labels,
            "per_class": per_class,
        }

    overall_metrics = _compute_metrics(y_true, y_pred)

    split_idx = max(1, int(np.floor(len(df) * (1.0 - unseen_fraction))))
    if split_idx < len(df):
        unseen_metrics = _compute_metrics(y_true[split_idx:], y_pred[split_idx:])
    else:
        unseen_metrics = overall_metrics

    imbalance = monitor_class_imbalance(y_true)
    return {
        "reference_source": reference_source,
        "overall": overall_metrics,
        "unseen_holdout": unseen_metrics,
        "class_imbalance": imbalance,
    }
