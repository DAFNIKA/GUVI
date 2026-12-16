"""End-to-end orchestration pipeline for review analysis and business insights."""

from __future__ import annotations

import time
from typing import Any

import pandas as pd

from src.evaluation import evaluate_sentiment_predictions
from src.llm_insights import (
    compute_competitor_benchmarks,
    generate_period_summaries,
    generate_recommendations,
)
from src.sentiment import analyze_sentiments
from src.topics import compute_aspect_sentiment_matrix, extract_review_themes, summarize_top_themes


def enrich_reviews(
    df: pd.DataFrame,
    sentiment_backend: str = "local_semantic",
    hf_model_name: str = "cardiffnlp/twitter-roberta-base-sentiment-latest",
    openai_api_key: str | None = None,
    openai_model: str = "gpt-4o-mini",
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Run sentiment classification and topic extraction across all reviews with timing metrics."""
    t0 = time.perf_counter()
    texts = df["review_text"].astype(str).tolist()

    sentiment_results, warning = analyze_sentiments(
        texts=texts,
        backend=sentiment_backend,
        hf_model_name=hf_model_name,
        openai_api_key=openai_api_key,
        openai_model=openai_model,
    )

    enriched = df.copy()
    enriched["sentiment"] = [r.sentiment for r in sentiment_results]
    enriched["sentiment_confidence"] = [r.confidence for r in sentiment_results]
    enriched["sentiment_backend"] = [r.backend_used for r in sentiment_results]

    theme_outputs = [
        extract_review_themes(text, sent)
        for text, sent in zip(texts, enriched["sentiment"].tolist())
    ]
    enriched["themes"] = [item["themes"] for item in theme_outputs]
    enriched["positive_themes"] = [item["positive_themes"] for item in theme_outputs]
    enriched["negative_themes"] = [item["negative_themes"] for item in theme_outputs]

    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    per_review_ms = elapsed_ms / max(len(enriched), 1)

    meta = {
        "total_time_ms": round(elapsed_ms, 1),
        "ms_per_review": round(per_review_ms, 2),
        "backend_used": sentiment_results[0].backend_used if sentiment_results else sentiment_backend,
        "warning": warning,
    }
    return enriched, meta


def run_business_insights(
    enriched_df: pd.DataFrame,
    target_business: str,
    summary_granularity: str = "month",
    openai_api_key: str | None = None,
    openai_model: str = "gpt-4o-mini",
) -> dict[str, Any]:
    """Compute themes, summaries, benchmarks, recommendations, and evaluation for a business."""
    target_df = enriched_df[enriched_df["business_name"] == target_business].copy()
    top_themes = summarize_top_themes(target_df, top_n=5)
    period_summaries = generate_period_summaries(
        enriched_df,
        business_name=target_business,
        granularity=summary_granularity,
        openai_api_key=openai_api_key,
        openai_model=openai_model,
    )
    recommendations = generate_recommendations(
        enriched_df,
        business_name=target_business,
        openai_api_key=openai_api_key,
        openai_model=openai_model,
    )
    competitor_benchmarks = compute_competitor_benchmarks(enriched_df)
    aspect_matrix = compute_aspect_sentiment_matrix(enriched_df)
    evaluation = evaluate_sentiment_predictions(target_df if not target_df.empty else enriched_df)

    return {
        "target_df": target_df,
        "top_themes": top_themes,
        "period_summaries": period_summaries,
        "recommendations": recommendations,
        "competitor_benchmarks": competitor_benchmarks,
        "aspect_matrix": aspect_matrix,
        "evaluation": evaluation,
    }
