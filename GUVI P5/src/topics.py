"""Thematic categorization and top positive/negative theme extraction."""

from __future__ import annotations

import re
from collections import Counter, defaultdict
from typing import Any

import pandas as pd

from src.sentiment import _lexicon_sentiment_scores

THEME_CATALOG: dict[str, dict[str, Any]] = {
    "Staff & Hospitality": {
        "key": "staff",
        "keywords": {
            "staff",
            "barista",
            "baristas",
            "team",
            "polite",
            "friendly",
            "welcoming",
            "courteous",
            "helpful",
            "smiling",
            "cheerful",
            "rude",
            "ignored",
            "hospitality",
            "rushed",
            "attentive",
            "chatty",
        },
        "pos_phrase": "Friendly & attentive staff",
        "neg_phrase": "Unhelpful or overwhelmed staff",
    },
    "Service Speed & Wait Time": {
        "key": "wait_time",
        "keywords": {
            "service",
            "wait",
            "waited",
            "waiting",
            "slow",
            "slower",
            "quick",
            "fast",
            "turnaround",
            "queue",
            "queues",
            "line",
            "minutes",
            "rush",
            "peak",
            "forever",
            "speed",
            "speedy",
            "mixed up",
        },
        "pos_phrase": "Fast & efficient service",
        "neg_phrase": "Slow service & long wait times",
    },
    "Food & Beverage Quality": {
        "key": "product_quality",
        "keywords": {
            "coffee",
            "espresso",
            "latte",
            "cappuccino",
            "mocha",
            "cold brew",
            "flat white",
            "americano",
            "tea",
            "hot chocolate",
            "pastry",
            "pastries",
            "croissants",
            "muffin",
            "brownies",
            "toast",
            "sandwiches",
            "sandwich",
            "food",
            "drink",
            "drinks",
            "delicious",
            "tasty",
            "fresh",
            "lukewarm",
            "burnt",
            "flavorful",
            "latte art",
        },
        "pos_phrase": "High-quality coffee & fresh food",
        "neg_phrase": "Inconsistent drink/food quality",
    },
    "Ambience & Seating": {
        "key": "ambience",
        "keywords": {
            "ambience",
            "atmosphere",
            "vibe",
            "cozy",
            "interior",
            "decor",
            "lighting",
            "music",
            "playlist",
            "seating",
            "seats",
            "chairs",
            "quiet",
            "noisy",
            "loud",
            "packed",
            "crowd",
            "wi-fi",
            "wifi",
            "remote work",
            "sterile",
        },
        "pos_phrase": "Cozy ambience & work-friendly vibe",
        "neg_phrase": "Crowded seating or noisy ambience",
    },
    "Cleanliness & Hygiene": {
        "key": "cleanliness",
        "keywords": {
            "clean",
            "cleanliness",
            "spotless",
            "dirty",
            "sticky",
            "dusty",
            "trash",
            "overflowing",
            "restroom",
            "tables",
            "floor",
            "floors",
            "well-maintained",
            "wiped",
            "cleared",
        },
        "pos_phrase": "Clean & well-maintained space",
        "neg_phrase": "Tables & restroom cleanliness gaps",
    },
    "Pricing & Value": {
        "key": "pricing",
        "keywords": {
            "price",
            "prices",
            "pricing",
            "pricey",
            "overpriced",
            "expensive",
            "affordable",
            "budget",
            "value",
            "worth",
            "rupee",
            "combos",
            "portion",
        },
        "pos_phrase": "Good value & fair pricing",
        "neg_phrase": "Perceived high pricing",
    },
}

_CLAUSE_SPLIT_RE = re.compile(r"\b(?:but|however|though|although|yet|while)\b|[,;]", re.IGNORECASE)


def _match_themes_in_text(text: str) -> list[str]:
    """Identify all thematic categories referenced in a text snippet."""
    lowered = text.lower()
    matched: list[str] = []
    for theme_name, meta in THEME_CATALOG.items():
        for kw in meta["keywords"]:
            if " " in kw:
                if kw in lowered:
                    matched.append(theme_name)
                    break
            elif re.search(rf"\b{re.escape(kw)}\b", lowered):
                matched.append(theme_name)
                break
    return matched


def _clause_polarity(clause: str, fallback_sentiment: str) -> str:
    """Estimate polarity for an individual clause to handle mixed-sentiment reviews."""
    scores = _lexicon_sentiment_scores(clause)
    if scores["positive"] > scores["negative"] + 0.08:
        return "positive"
    if scores["negative"] > scores["positive"] + 0.08:
        return "negative"
    return fallback_sentiment


def extract_review_themes(text: str, overall_sentiment: str) -> dict[str, Any]:
    """Extract matched themes and classify each theme mention as positive, neutral, or negative."""
    clauses = [c.strip() for c in _CLAUSE_SPLIT_RE.split(text) if c.strip()]
    if not clauses:
        clauses = [text]

    theme_polarities: dict[str, str] = {}
    for clause in clauses:
        clause_themes = _match_themes_in_text(clause)
        if not clause_themes:
            continue
        polarity = _clause_polarity(clause, overall_sentiment)
        for theme in clause_themes:
            existing = theme_polarities.get(theme)
            if existing is None or (existing == "neutral" and polarity != "neutral"):
                theme_polarities[theme] = polarity
            elif existing != polarity and polarity == "negative":
                # Preserve negative aspect flags in mixed clauses so issues aren't masked
                theme_polarities[theme] = "negative"

    if not theme_polarities:
        full_matches = _match_themes_in_text(text)
        for theme in full_matches:
            theme_polarities[theme] = overall_sentiment

    return {
        "themes": list(theme_polarities.keys()),
        "positive_themes": [t for t, pol in theme_polarities.items() if pol == "positive"],
        "negative_themes": [t for t, pol in theme_polarities.items() if pol == "negative"],
        "theme_polarities": theme_polarities,
    }


def summarize_top_themes(df: pd.DataFrame, top_n: int = 5) -> dict[str, list[dict[str, Any]]]:
    """Aggregate top recurring positive and negative themes with counts and sample quotes."""
    pos_counts: Counter[str] = Counter()
    neg_counts: Counter[str] = Counter()
    pos_quotes: dict[str, list[str]] = defaultdict(list)
    neg_quotes: dict[str, list[str]] = defaultdict(list)

    total_reviews = max(len(df), 1)
    for _, row in df.iterrows():
        quote = str(row["review_text"])
        for theme in row.get("positive_themes", []):
            pos_counts[theme] += 1
            if len(pos_quotes[theme]) < 3:
                pos_quotes[theme].append(quote)
        for theme in row.get("negative_themes", []):
            neg_counts[theme] += 1
            if len(neg_quotes[theme]) < 3:
                neg_quotes[theme].append(quote)

    def _format(
        counts: Counter[str],
        quotes: dict[str, list[str]],
        phrase_key: str,
    ) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []
        for theme, count in counts.most_common(top_n):
            items.append(
                {
                    "theme": theme,
                    "label": THEME_CATALOG[theme][phrase_key],
                    "mentions": int(count),
                    "share_pct": round((count / total_reviews) * 100.0, 1),
                    "sample_quotes": quotes[theme],
                }
            )
        return items

    return {
        "positive": _format(pos_counts, pos_quotes, "pos_phrase"),
        "negative": _format(neg_counts, neg_quotes, "neg_phrase"),
    }


def compute_aspect_sentiment_matrix(df: pd.DataFrame) -> pd.DataFrame:
    """Compute positive/negative mention rate per theme and business for benchmarking."""
    records: list[dict[str, Any]] = []
    for business, group in df.groupby("business_name"):
        total = max(len(group), 1)
        for theme in THEME_CATALOG:
            pos_hits = sum(theme in themes for themes in group["positive_themes"])
            neg_hits = sum(theme in themes for themes in group["negative_themes"])
            mentions = pos_hits + neg_hits
            net_score = ((pos_hits - neg_hits) / mentions * 100.0) if mentions > 0 else 0.0
            records.append(
                {
                    "business_name": business,
                    "theme": theme,
                    "positive_mentions": pos_hits,
                    "negative_mentions": neg_hits,
                    "total_mentions": mentions,
                    "mention_rate_pct": round(mentions / total * 100.0, 1),
                    "net_sentiment_score": round(net_score, 1),
                }
            )
    return pd.DataFrame(records)
