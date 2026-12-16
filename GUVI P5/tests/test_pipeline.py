"""Unit and integration tests for Business Reputation & Insights Analyzer."""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

import pandas as pd
import pytest

from src.evaluation import evaluate_sentiment_predictions, monitor_class_imbalance
from src.pipeline import enrich_reviews, run_business_insights
from src.preprocessing import (
    clean_review_text,
    load_reviews_from_path,
    normalize_and_preprocess,
    parse_review_date,
)
from src.topics import extract_review_themes

ROOT_DIR = Path(__file__).resolve().parent.parent
SAMPLE_CSV = ROOT_DIR / "data" / "sample_reviews.csv"
SAMPLE_JSON = ROOT_DIR / "data" / "sample_reviews_serpapi.json"


def test_clean_review_text_removes_html_and_urls() -> None:
    raw = "<b>Great coffee!</b>   Visit https://example.com\nVery friendly staff."
    assert clean_review_text(raw) == "Great coffee! Visit Very friendly staff."


def test_parse_review_date_handles_relative_and_iso() -> None:
    ref = datetime(2026, 12, 16)
    iso_ts = parse_review_date("2026-11-20", reference_date=ref)
    rel_ts = parse_review_date("2 weeks ago", reference_date=ref)
    assert iso_ts == pd.Timestamp("2026-11-20")
    assert rel_ts == pd.Timestamp("2026-12-02")


def test_serpapi_json_ingestion_and_preprocessing() -> None:
    raw_df = load_reviews_from_path(SAMPLE_JSON)
    cleaned, stats = normalize_and_preprocess(raw_df)
    assert len(cleaned) == 8
    assert stats["businesses"] == ["Brew & Bean Bistro"]
    assert set(["user", "rating", "parsed_date", "review_text", "week", "month"]).issubset(
        cleaned.columns
    )


def test_preprocessing_validates_required_columns() -> None:
    bad_df = pd.DataFrame({"foo": ["bar"]})
    with pytest.raises(ValueError, match="missing required column"):
        normalize_and_preprocess(bad_df)


def test_extract_review_themes_handles_mixed_clauses() -> None:
    text = "The staff is super friendly, but the wait time was slow and tables were sticky."
    res = extract_review_themes(text, overall_sentiment="neutral")
    assert "Staff & Hospitality" in res["positive_themes"]
    assert "Service Speed & Wait Time" in res["negative_themes"]
    assert "Cleanliness & Hygiene" in res["negative_themes"]


def test_class_imbalance_monitoring() -> None:
    balanced = ["positive"] * 10 + ["neutral"] * 10 + ["negative"] * 10
    skewed = ["positive"] * 25 + ["neutral"] * 3 + ["negative"] * 2
    assert monitor_class_imbalance(balanced)["is_imbalanced"] is False
    skewed_report = monitor_class_imbalance(skewed)
    assert skewed_report["is_imbalanced"] is True
    assert skewed_report["imbalance_ratio"] == 12.5


def test_end_to_end_sample_pipeline() -> None:
    raw_df = load_reviews_from_path(SAMPLE_CSV)
    cleaned_df, stats = normalize_and_preprocess(raw_df)
    assert stats["valid_rows"] == len(cleaned_df)

    enriched_df, perf_meta = enrich_reviews(cleaned_df, sentiment_backend="local_semantic")
    assert perf_meta["total_time_ms"] > 0
    assert enriched_df["sentiment"].isin(["positive", "neutral", "negative"]).all()

    insights = run_business_insights(
        enriched_df=enriched_df,
        target_business="Brew & Bean Bistro",
        summary_granularity="month",
    )
    assert len(insights["top_themes"]["positive"]) > 0
    assert len(insights["top_themes"]["negative"]) > 0
    assert len(insights["period_summaries"]) >= 3
    assert len(insights["recommendations"]["operational_improvements"]) >= 1
    assert len(insights["recommendations"]["competitor_highlights"]) >= 1
    assert len(insights["competitor_benchmarks"]) == 3

    eval_res = evaluate_sentiment_predictions(insights["target_df"])
    assert eval_res["overall"]["accuracy"] >= 0.70
    assert eval_res["unseen_holdout"]["sample_size"] > 0


def test_langflow_json_is_valid_graph() -> None:
    flow_path = ROOT_DIR / "langflow" / "reputation_analyzer_flow.json"
    payload = json.loads(flow_path.read_text(encoding="utf-8"))
    nodes = payload["data"]["nodes"]
    edges = payload["data"]["edges"]
    assert len(nodes) >= 5
    assert len(edges) >= 4
