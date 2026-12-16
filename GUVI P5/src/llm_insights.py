"""LLM-powered summarization, operational recommendations, and competitor highlights."""

from __future__ import annotations

import json
import os
from typing import Any

import pandas as pd
import requests

from src.prompts import (
    PERIOD_SUMMARY_SYSTEM_PROMPT,
    PERIOD_SUMMARY_USER_TEMPLATE,
    RECOMMENDATION_SYSTEM_PROMPT,
    RECOMMENDATION_USER_TEMPLATE,
)
from src.topics import compute_aspect_sentiment_matrix, summarize_top_themes

_THEME_ACTION_PLAYBOOK: dict[str, str] = {
    "Service Speed & Wait Time": (
        "Add cross-trained counter/barista coverage during peak weekend & lunch windows and "
        "separate online pickup orders from walk-in queues."
    ),
    "Cleanliness & Hygiene": (
        "Institute 30-minute table-bussing and restroom inspection checklists during busy shifts "
        "with dedicated floor-reset ownership."
    ),
    "Pricing & Value": (
        "Introduce value combos (coffee + pastry bundles) and highlight portion sizes/specialty "
        "ingredients clearly on menu boards."
    ),
    "Food & Beverage Quality": (
        "Standardize beverage temperature checks and order-verification tickets before handoff "
        "to prevent lukewarm drinks or mix-ups."
    ),
    "Ambience & Seating": (
        "Optimize seating turnover with clear laptop-friendly zones and manage acoustic levels "
        "near espresso equipment."
    ),
    "Staff & Hospitality": (
        "Run quick shift-huddle coaching on warm customer acknowledgment even when queues build up."
    ),
}


def _call_openai_text(
    system_prompt: str,
    user_prompt: str,
    api_key: str,
    model: str = "gpt-4o-mini",
    json_mode: bool = False,
    timeout: int = 45,
) -> str:
    """Send a chat completion request to OpenAI API."""
    payload: dict[str, Any] = {
        "model": model,
        "temperature": 0.2,
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_prompt},
        ],
    }
    if json_mode:
        payload["response_format"] = {"type": "json_object"}

    response = requests.post(
        "https://api.openai.com/v1/chat/completions",
        headers={
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
        },
        json=payload,
        timeout=timeout,
    )
    response.raise_for_status()
    return str(response.json()["choices"][0]["message"]["content"]).strip()


def generate_period_summaries(
    df: pd.DataFrame,
    business_name: str,
    granularity: str = "month",
    openai_api_key: str | None = None,
    openai_model: str = "gpt-4o-mini",
) -> list[dict[str, Any]]:
    """Generate weekly or monthly executive summaries for customer feedback."""
    subset = df[df["business_name"] == business_name].copy()
    if subset.empty:
        return []

    period_col = "week" if granularity == "week" else "month"
    resolved_key = (openai_api_key or os.getenv("OPENAI_API_KEY", "")).strip()

    summaries: list[dict[str, Any]] = []
    for period_val, group in subset.groupby(period_col, sort=True):
        label = (
            period_val.strftime("%Y-%m-%d")
            if isinstance(period_val, pd.Timestamp)
            else str(period_val)
        )
        total = len(group)
        avg_rating = float(group["rating"].mean())
        pos_pct = float((group["sentiment"] == "positive").mean() * 100.0)
        neu_pct = float((group["sentiment"] == "neutral").mean() * 100.0)
        neg_pct = float((group["sentiment"] == "negative").mean() * 100.0)

        themes = summarize_top_themes(group, top_n=3)
        top_pos = ", ".join(f"{t['theme']} ({t['mentions']})" for t in themes["positive"]) or "None"
        top_neg = ", ".join(f"{t['theme']} ({t['mentions']})" for t in themes["negative"]) or "None"

        quotes = [f"- ({r['rating']}★) {r['review_text']}" for _, r in group.head(4).iterrows()]
        summary_text = ""
        generator = "Structured NLP Synthesizer"

        if resolved_key:
            try:
                prompt = PERIOD_SUMMARY_USER_TEMPLATE.format(
                    business_name=business_name,
                    period_label=label,
                    total_reviews=total,
                    avg_rating=avg_rating,
                    positive_pct=pos_pct,
                    neutral_pct=neu_pct,
                    negative_pct=neg_pct,
                    top_positive=top_pos,
                    top_negative=top_neg,
                    quotes_block="\n".join(quotes),
                )
                summary_text = _call_openai_text(
                    PERIOD_SUMMARY_SYSTEM_PROMPT,
                    prompt,
                    api_key=resolved_key,
                    model=openai_model,
                    json_mode=False,
                )
                generator = f"OpenAI ({openai_model})"
            except Exception:
                summary_text = ""

        if not summary_text:
            pos_clause = (
                f"Strengths centered on {top_pos}."
                if themes["positive"]
                else "No dominant positive theme stood out."
            )
            neg_clause = (
                f"Primary friction points involved {top_neg}."
                if themes["negative"]
                else "No recurring operational complaints were logged."
            )
            summary_text = (
                f"Across {total} reviews in {label}, {business_name} averaged {avg_rating:.2f}/5.0 "
                f"({pos_pct:.0f}% positive, {neg_pct:.0f}% negative). {pos_clause} {neg_clause}"
            )

        summaries.append(
            {
                "period": label,
                "reviews": total,
                "avg_rating": round(avg_rating, 2),
                "positive_pct": round(pos_pct, 1),
                "negative_pct": round(neg_pct, 1),
                "summary": summary_text,
                "generator": generator,
            }
        )
    return summaries


def compute_competitor_benchmarks(df: pd.DataFrame) -> pd.DataFrame:
    """Summarize overall ratings, review counts, and sentiment ratios per business."""
    rows: list[dict[str, Any]] = []
    for business, group in df.groupby("business_name"):
        total = len(group)
        pos_pct = float((group["sentiment"] == "positive").mean() * 100.0)
        neu_pct = float((group["sentiment"] == "neutral").mean() * 100.0)
        neg_pct = float((group["sentiment"] == "negative").mean() * 100.0)
        rows.append(
            {
                "business_name": business,
                "reviews": total,
                "avg_rating": round(float(group["rating"].mean()), 2),
                "positive_pct": round(pos_pct, 1),
                "neutral_pct": round(neu_pct, 1),
                "negative_pct": round(neg_pct, 1),
                "net_sentiment_index": round(pos_pct - neg_pct, 1),
            }
        )
    return pd.DataFrame(rows).sort_values(["avg_rating", "net_sentiment_index"], ascending=False)


def _compute_trend_delta(target_df: pd.DataFrame) -> dict[str, Any]:
    """Compare recent half of reviews vs earlier half to identify emerging shifts."""
    ordered = target_df.sort_values("parsed_date").reset_index(drop=True)
    if len(ordered) < 4:
        return {
            "has_trend": False,
            "summary_text": "Insufficient chronological volume to compute multi-period drift.",
            "rating_delta": 0.0,
            "neg_pct_delta": 0.0,
            "rising_negative_themes": [],
        }

    midpoint = len(ordered) // 2
    earlier = ordered.iloc[:midpoint]
    recent = ordered.iloc[midpoint:]

    rating_delta = round(float(recent["rating"].mean() - earlier["rating"].mean()), 2)
    earlier_neg = float((earlier["sentiment"] == "negative").mean() * 100.0)
    recent_neg = float((recent["sentiment"] == "negative").mean() * 100.0)
    neg_delta = round(recent_neg - earlier_neg, 1)

    recent_themes = summarize_top_themes(recent, top_n=3)["negative"]
    rising_neg = [t["theme"] for t in recent_themes]

    direction = "improved" if rating_delta > 0.1 else ("declined" if rating_delta < -0.1 else "remained steady")
    summary_text = (
        f"Average rating {direction} by {rating_delta:+.2f} stars in the recent half "
        f"({recent['rating'].mean():.2f} vs {earlier['rating'].mean():.2f}), while negative "
        f"sentiment shifted by {neg_delta:+.1f} percentage points."
    )
    return {
        "has_trend": True,
        "summary_text": summary_text,
        "rating_delta": rating_delta,
        "neg_pct_delta": neg_delta,
        "rising_negative_themes": rising_neg,
    }


def generate_recommendations(
    df: pd.DataFrame,
    business_name: str,
    openai_api_key: str | None = None,
    openai_model: str = "gpt-4o-mini",
) -> dict[str, Any]:
    """Produce operational, trend-based, and competitor recommendations."""
    target_df = df[df["business_name"] == business_name].copy()
    if target_df.empty:
        return {
            "operational_improvements": [],
            "trend_recommendations": [],
            "competitor_highlights": [],
            "generator": "None",
            "prompt_preview": "",
        }

    top_themes = summarize_top_themes(target_df, top_n=5)
    trend = _compute_trend_delta(target_df)
    bench_df = compute_competitor_benchmarks(df)
    aspect_df = compute_aspect_sentiment_matrix(df)

    top_pos_str = ", ".join(f"{t['theme']} ({t['mentions']})" for t in top_themes["positive"]) or "None"
    top_neg_str = ", ".join(f"{t['theme']} ({t['mentions']})" for t in top_themes["negative"]) or "None"

    comp_lines = [
        f"- {r['business_name']}: {r['avg_rating']:.2f}★ ({r['reviews']} reviews, "
        f"{r['positive_pct']:.1f}% pos / {r['negative_pct']:.1f}% neg)"
        for _, r in bench_df.iterrows()
    ]

    prompt_preview = RECOMMENDATION_USER_TEMPLATE.format(
        business_name=business_name,
        total_reviews=len(target_df),
        avg_rating=float(target_df["rating"].mean()),
        positive_pct=float((target_df["sentiment"] == "positive").mean() * 100.0),
        neutral_pct=float((target_df["sentiment"] == "neutral").mean() * 100.0),
        negative_pct=float((target_df["sentiment"] == "negative").mean() * 100.0),
        top_positive=top_pos_str,
        top_negative=top_neg_str,
        trend_summary=trend["summary_text"],
        competitor_summary="\n".join(comp_lines),
    )

    resolved_key = (openai_api_key or os.getenv("OPENAI_API_KEY", "")).strip()
    if resolved_key:
        try:
            raw = _call_openai_text(
                RECOMMENDATION_SYSTEM_PROMPT,
                prompt_preview,
                api_key=resolved_key,
                model=openai_model,
                json_mode=True,
            )
            parsed = json.loads(raw)
            return {
                "operational_improvements": parsed.get("operational_improvements", []),
                "trend_recommendations": parsed.get("trend_recommendations", []),
                "competitor_highlights": parsed.get("competitor_highlights", []),
                "generator": f"OpenAI ({openai_model})",
                "prompt_preview": prompt_preview,
            }
        except Exception:
            pass

    # Deterministic, evidence-grounded recommendation synthesis
    operational: list[str] = []
    for item in top_themes["negative"][:4]:
        theme = item["theme"]
        action = _THEME_ACTION_PLAYBOOK.get(
            theme,
            f"Audit recurring customer complaints regarding {theme.lower()}.",
        )
        operational.append(
            f"**{theme}** ({item['mentions']} negative mentions, {item['share_pct']}% of reviews): {action}"
        )
    if not operational:
        operational.append(
            "Maintain current SOPs and launch a light post-visit QR feedback check to sustain high ratings."
        )

    trend_recs: list[str] = [trend["summary_text"]]
    if trend["neg_pct_delta"] > 5.0 and trend["rising_negative_themes"]:
        themes_list = ", ".join(trend["rising_negative_themes"])
        trend_recs.append(
            f"Prioritize immediate root-cause fixes for **{themes_list}**, which drove the recent "
            f"{trend['neg_pct_delta']:+.1f} pp increase in negative feedback."
        )
    elif trend["rating_delta"] > 0:
        trend_recs.append(
            "Recent rating momentum is positive—reinforce winning practices by spotlighting top-rated "
            "team members and best-selling menu items."
        )
    else:
        trend_recs.append(
            "Monitor weekly peak-hour throughput and cleanliness scores to prevent gradual rating drift."
        )

    competitor_highlights: list[str] = []
    peers = bench_df[bench_df["business_name"] != business_name]
    if peers.empty:
        competitor_highlights.append(
            "Upload reviews for nearby competitors (with a `business_name` column) to unlock "
            "multi-business competitive benchmarking."
        )
    else:
        target_row = bench_df[bench_df["business_name"] == business_name].iloc[0]
        top_peer = peers.iloc[0]
        rating_gap = round(float(target_row["avg_rating"] - top_peer["avg_rating"]), 2)
        gap_phrase = "ahead of" if rating_gap >= 0 else "behind"
        competitor_highlights.append(
            f"{business_name} holds a **{target_row['avg_rating']:.2f}★** rating "
            f"({abs(rating_gap):.2f}★ {gap_phrase} top peer **{top_peer['business_name']}** at "
            f"{top_peer['avg_rating']:.2f}★)."
        )

        target_aspects = aspect_df[aspect_df["business_name"] == business_name].set_index("theme")
        peer_aspects = (
            aspect_df[aspect_df["business_name"] != business_name]
            .groupby("theme")["net_sentiment_score"]
            .mean()
        )
        diffs = (target_aspects["net_sentiment_score"] - peer_aspects).dropna().sort_values()
        if not diffs.empty:
            weakest_theme = diffs.index[0]
            strongest_theme = diffs.index[-1]
            competitor_highlights.append(
                f"Competitive advantage in **{strongest_theme}** "
                f"(+{diffs.iloc[-1]:.1f} net sentiment vs peer average)."
            )
            competitor_highlights.append(
                f"Biggest competitive gap in **{weakest_theme}** "
                f"({diffs.iloc[0]:+.1f} net sentiment vs peer average)—closing this gap offers "
                "the fastest path to outperforming nearby competitors."
            )

    return {
        "operational_improvements": operational,
        "trend_recommendations": trend_recs,
        "competitor_highlights": competitor_highlights,
        "generator": "Prompt-Engineered Local Synthesizer",
        "prompt_preview": prompt_preview,
    }
