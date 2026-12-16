"""Prompt templates for LLM-powered sentiment, summarization, and recommendations."""

from __future__ import annotations

SENTIMENT_TOPIC_SYSTEM_PROMPT = (
    "You are an expert retail and hospitality customer-experience analyst. "
    "Analyze Google Maps customer reviews accurately without inventing facts."
)

SENTIMENT_TOPIC_USER_TEMPLATE = """Analyze the following batch of Google Maps reviews.
For each review, return a JSON object inside a JSON array `results` with:
- "index": integer index matching the input
- "sentiment": one of ["positive", "neutral", "negative"]
- "confidence": float between 0.0 and 1.0
- "topics": list of relevant themes from ["service", "staff", "pricing", "ambience", "cleanliness", "product_quality", "wait_time"]

Reviews:
{reviews_block}

Respond ONLY with valid JSON: {{"results": [...]}}."""

PERIOD_SUMMARY_SYSTEM_PROMPT = (
    "You are a business intelligence analyst summarizing customer feedback trends "
    "for local business owners. Be concise, concrete, and grounded strictly in the metrics."
)

PERIOD_SUMMARY_USER_TEMPLATE = """Summarize customer feedback for {business_name} during {period_label}.

Metrics:
- Total reviews: {total_reviews}
- Average rating: {avg_rating:.2f}/5.0
- Sentiment breakdown: {positive_pct:.1f}% positive, {neutral_pct:.1f}% neutral, {negative_pct:.1f}% negative
- Top positive themes: {top_positive}
- Top negative themes: {top_negative}
- Sample customer quotes:
{quotes_block}

Write a concise 2-3 sentence executive summary highlighting what customers loved, what caused friction, and any notable shift."""

RECOMMENDATION_SYSTEM_PROMPT = (
    "You are an operations consultant for retail and food-service businesses. "
    "Translate review analytics and competitor benchmarks into specific, prioritized actions."
)

RECOMMENDATION_USER_TEMPLATE = """Generate actionable business recommendations for {business_name}.

Overall Reputation Snapshot:
- Reviews analyzed: {total_reviews} | Average Rating: {avg_rating:.2f}/5.0
- Sentiment split: Positive {positive_pct:.1f}%, Neutral {neutral_pct:.1f}%, Negative {negative_pct:.1f}%
- Top recurring positive themes: {top_positive}
- Top recurring negative themes: {top_negative}
- Recent trend comparison (latest vs earlier period): {trend_summary}
- Competitor benchmark snapshot:
{competitor_summary}

Return valid JSON with three keys:
- "operational_improvements": list of 3-4 concise action items with expected impact
- "trend_recommendations": list of 2-3 recommendations addressing recent shifts over time
- "competitor_highlights": list of 2-3 competitive takeaways comparing {business_name} against nearby peers"""


def build_reviews_batch_prompt(indexed_reviews: list[tuple[int, str]]) -> str:
    """Format an indexed batch of reviews for structured LLM analysis."""
    lines = [f"[{idx}] {text}" for idx, text in indexed_reviews]
    return SENTIMENT_TOPIC_USER_TEMPLATE.format(reviews_block="\n".join(lines))
