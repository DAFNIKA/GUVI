"""Streamlit Dashboard for Business Reputation & Insights Analyzer."""

from __future__ import annotations

import json
from io import StringIO
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from src.pipeline import enrich_reviews, run_business_insights
from src.preprocessing import (
    dataframe_to_csv_bytes,
    dataframe_to_json_bytes,
    load_reviews_from_bytes,
    load_reviews_from_path,
    normalize_and_preprocess,
)

SAMPLE_CSV_PATH = Path(__file__).parent / "data" / "sample_reviews.csv"
SAMPLE_JSON_PATH = Path(__file__).parent / "data" / "sample_reviews_serpapi.json"
LANGFLOW_PATH = Path(__file__).parent / "langflow" / "reputation_analyzer_flow.json"

SENTIMENT_COLORS = {
    "positive": "#16a34a",
    "neutral": "#d97706",
    "negative": "#dc2626",
}

st.set_page_config(
    page_title="Business Reputation & Insights Analyzer",
    page_icon="⭐",
    layout="wide",
    initial_sidebar_state="expanded",
)


@st.cache_data(show_spinner=False)
def _load_and_preprocess_sample() -> tuple[pd.DataFrame, dict]:
    raw = load_reviews_from_path(SAMPLE_CSV_PATH)
    return normalize_and_preprocess(raw)


@st.cache_data(show_spinner=False)
def _analyze_cached(
    records_json: str,
    sentiment_backend: str,
    hf_model_name: str,
    openai_api_key: str,
    openai_model: str,
) -> tuple[pd.DataFrame, dict]:
    df = pd.read_json(StringIO(records_json), orient="split")
    df["parsed_date"] = pd.to_datetime(df["parsed_date"])
    df["week"] = pd.to_datetime(df["week"])
    return enrich_reviews(
        df,
        sentiment_backend=sentiment_backend,
        hf_model_name=hf_model_name,
        openai_api_key=openai_api_key or None,
        openai_model=openai_model,
    )


def _render_theme_chart(themes: list[dict], title: str, color: str) -> None:
    if not themes:
        st.info(f"No recurring {title.lower()} detected in the current selection.")
        return
    theme_df = pd.DataFrame(themes).sort_values("mentions", ascending=True)
    fig = px.bar(
        theme_df,
        x="mentions",
        y="theme",
        orientation="h",
        text="share_pct",
        title=title,
        color_discrete_sequence=[color],
    )
    fig.update_traces(texttemplate="%{x} mentions (%{text}%)", textposition="outside")
    fig.update_layout(
        height=320,
        margin=dict(l=10, r=60, t=45, b=10),
        xaxis_title="Review Mentions",
        yaxis_title="",
    )
    st.plotly_chart(fig, use_container_width=True)

    for item in themes:
        with st.expander(f"{item['theme']} — {item['mentions']} mentions ({item['share_pct']}%)"):
            st.caption(item["label"])
            for quote in item["sample_quotes"]:
                st.markdown(f"> {quote}")


def _build_markdown_report(
    business_name: str,
    target_df: pd.DataFrame,
    insights: dict,
    perf_meta: dict,
) -> str:
    pos_pct = (target_df["sentiment"] == "positive").mean() * 100.0
    neg_pct = (target_df["sentiment"] == "negative").mean() * 100.0
    recs = insights["recommendations"]

    lines = [
        f"# Business Reputation & Insights Report — {business_name}",
        "",
        f"- **Reviews Analyzed:** {len(target_df)}",
        f"- **Average Rating:** {target_df['rating'].mean():.2f} / 5.0",
        f"- **Positive Sentiment:** {pos_pct:.1f}% | **Negative Sentiment:** {neg_pct:.1f}%",
        f"- **NLP Backend:** `{perf_meta['backend_used']}` ({perf_meta['ms_per_review']} ms/review)",
        "",
        "## Operational Improvement Recommendations",
    ]
    lines.extend(f"- {item}" for item in recs["operational_improvements"])
    lines.append("")
    lines.append("## Trend-Based Recommendations")
    lines.extend(f"- {item}" for item in recs["trend_recommendations"])
    lines.append("")
    lines.append("## Competitor Comparison Highlights")
    lines.extend(f"- {item}" for item in recs["competitor_highlights"])
    return "\n".join(lines)


def main() -> None:
    st.title("⭐ Business Reputation & Insights Analyzer")
    st.caption(
        "AI-powered Google Maps review analytics with sentiment classification, thematic extraction, "
        "competitive benchmarking, and LLM operational recommendations."
    )

    with st.sidebar:
        st.header("1. Data Source")
        data_mode = st.radio(
            "Choose review dataset",
            ["Built-in Sample Dataset", "Upload CSV / JSON"],
            index=0,
        )

        raw_df: pd.DataFrame | None = None
        prep_stats: dict | None = None

        if data_mode == "Built-in Sample Dataset":
            raw_df, prep_stats = _load_and_preprocess_sample()
        else:
            uploaded = st.file_uploader(
                "Upload Google Maps reviews (.csv or .json)",
                type=["csv", "json"],
                help="Supports tabular CSV/JSON (user, rating, date, review_text) or SerpAPI JSON.",
            )
            if uploaded is not None:
                try:
                    loaded = load_reviews_from_bytes(uploaded.getvalue(), uploaded.name)
                    raw_df, prep_stats = normalize_and_preprocess(
                        loaded,
                        default_business_name=Path(uploaded.name).stem,
                    )
                except Exception as exc:
                    st.error(f"Could not parse uploaded file: {exc}")
                    st.stop()
            else:
                st.info("Upload a CSV or JSON file, or switch to the built-in sample dataset.")
                if SAMPLE_CSV_PATH.exists():
                    st.download_button(
                        "Download Sample CSV Template",
                        data=SAMPLE_CSV_PATH.read_bytes(),
                        file_name="sample_reviews.csv",
                        mime="text/csv",
                    )
                if SAMPLE_JSON_PATH.exists():
                    st.download_button(
                        "Download Sample SerpAPI JSON",
                        data=SAMPLE_JSON_PATH.read_bytes(),
                        file_name="sample_reviews_serpapi.json",
                        mime="application/json",
                    )
                st.stop()

        st.header("2. NLP & LLM Engine")
        backend_choice = st.selectbox(
            "Sentiment Model Backend",
            [
                "Local Semantic + Hybrid (Fast / Offline HF)",
                "Hugging Face Transformers Pipeline",
                "OpenAI LLM (Requires API Key)",
            ],
            index=0,
        )
        backend_map = {
            "Local Semantic + Hybrid (Fast / Offline HF)": "local_semantic",
            "Hugging Face Transformers Pipeline": "huggingface_pipeline",
            "OpenAI LLM (Requires API Key)": "openai",
        }
        sentiment_backend = backend_map[backend_choice]

        hf_model_name = "cardiffnlp/twitter-roberta-base-sentiment-latest"
        if sentiment_backend == "huggingface_pipeline":
            hf_model_name = st.text_input(
                "Hugging Face Model ID",
                value=hf_model_name,
                help="Any Hugging Face text-classification / sentiment model.",
            )

        openai_api_key = st.text_input(
            "Optional OpenAI API Key",
            type="password",
            help="Used for OpenAI sentiment and/or richer LLM summaries & recommendations.",
        )
        openai_model = st.selectbox("OpenAI Model", ["gpt-4o-mini", "gpt-4o"], index=0)

        st.header("3. Filters & Granularity")
        businesses = prep_stats["businesses"]
        target_business = st.selectbox("Primary Business", businesses, index=0)
        summary_granularity = st.radio("Summary & Trend Granularity", ["month", "week"], index=0)
        rating_range = st.slider("Filter by Star Rating", 1.0, 5.0, (1.0, 5.0), step=1.0)

    filtered_input = raw_df[
        (raw_df["rating"] >= rating_range[0]) & (raw_df["rating"] <= rating_range[1])
    ].copy()
    if filtered_input.empty:
        st.warning("No reviews match the selected rating filter. Adjust the slider in the sidebar.")
        st.stop()

    with st.spinner("Running NLP sentiment classification and thematic extraction..."):
        enriched_df, perf_meta = _analyze_cached(
            filtered_input.to_json(orient="split", date_format="iso"),
            sentiment_backend=sentiment_backend,
            hf_model_name=hf_model_name,
            openai_api_key=openai_api_key,
            openai_model=openai_model,
        )

    if perf_meta.get("warning"):
        st.warning(perf_meta["warning"])

    if target_business not in enriched_df["business_name"].unique():
        target_business = enriched_df["business_name"].iloc[0]

    insights = run_business_insights(
        enriched_df=enriched_df,
        target_business=target_business,
        summary_granularity=summary_granularity,
        openai_api_key=openai_api_key or None,
        openai_model=openai_model,
    )
    target_df = insights["target_df"]

    # KPI Row
    pos_pct = float((target_df["sentiment"] == "positive").mean() * 100.0)
    neg_pct = float((target_df["sentiment"] == "negative").mean() * 100.0)
    avg_rating = float(target_df["rating"].mean())

    k1, k2, k3, k4, k5 = st.columns(5)
    k1.metric("Target Reviews", f"{len(target_df)}", help=f"Total dataset: {len(enriched_df)} reviews")
    k2.metric("Average Rating", f"{avg_rating:.2f} ★")
    k3.metric("Positive Sentiment", f"{pos_pct:.1f}%")
    k4.metric("Negative Sentiment", f"{neg_pct:.1f}%")
    k5.metric(
        "Processing Speed",
        f"{perf_meta['ms_per_review']} ms/rev",
        delta=f"{perf_meta['total_time_ms']} ms total",
    )

    tab_overview, tab_themes, tab_recs, tab_bench, tab_eval = st.tabs(
        [
            "📈 Sentiment Trends",
            "🏷️ Themes & Summaries",
            "💡 Recommendations & Flow",
            "🏆 Competitive Benchmark",
            "🧪 Evaluation & Data",
        ]
    )

    with tab_overview:
        st.subheader(f"Sentiment & Rating Trend Over Time — {target_business}")
        period_col = "week" if summary_granularity == "week" else "month"
        trend_df = (
            target_df.groupby([period_col, "sentiment"]).size().reset_index(name="count")
        )
        rating_trend = (
            target_df.groupby(period_col)["rating"].mean().reset_index(name="avg_rating")
        )

        col_left, col_right = st.columns([2, 1])
        with col_left:
            fig_trend = px.bar(
                trend_df,
                x=period_col,
                y="count",
                color="sentiment",
                barmode="stack",
                color_discrete_map=SENTIMENT_COLORS,
                title=f"Review Sentiment Trend ({summary_granularity.title()}ly)",
            )
            fig_trend.update_layout(xaxis_title="Period", yaxis_title="Number of Reviews", height=370)
            st.plotly_chart(fig_trend, use_container_width=True)

        with col_right:
            sent_counts = target_df["sentiment"].value_counts().reset_index()
            sent_counts.columns = ["sentiment", "count"]
            fig_pie = px.pie(
                sent_counts,
                names="sentiment",
                values="count",
                hole=0.48,
                color="sentiment",
                color_discrete_map=SENTIMENT_COLORS,
                title="Sentiment Split",
            )
            fig_pie.update_layout(height=370)
            st.plotly_chart(fig_pie, use_container_width=True)

        fig_rating = px.line(
            rating_trend,
            x=period_col,
            y="avg_rating",
            markers=True,
            title=f"Average Star Rating Trajectory ({summary_granularity.title()}ly)",
        )
        fig_rating.update_yaxes(range=[1, 5.2])
        fig_rating.update_layout(height=280, xaxis_title="Period", yaxis_title="Avg Rating (★)")
        st.plotly_chart(fig_rating, use_container_width=True)

    with tab_themes:
        st.subheader(f"Top 5 Recurring Positive & Negative Themes — {target_business}")
        c_pos, c_neg = st.columns(2)
        with c_pos:
            _render_theme_chart(
                insights["top_themes"]["positive"],
                "Top 5 Recurring Positive Themes",
                "#16a34a",
            )
        with c_neg:
            _render_theme_chart(
                insights["top_themes"]["negative"],
                "Top 5 Recurring Negative Themes",
                "#dc2626",
            )

        st.divider()
        st.subheader(f"{summary_granularity.title()}ly Summarized Customer Insights")
        for item in insights["period_summaries"]:
            with st.container(border=True):
                h_col, m_col = st.columns([3, 1])
                h_col.markdown(f"**Period: {item['period']}** · *{item['generator']}*")
                m_col.markdown(
                    f"`{item['reviews']} reviews` · `{item['avg_rating']}★` · `{item['positive_pct']}% pos`"
                )
                st.write(item["summary"])

    with tab_recs:
        recs = insights["recommendations"]
        st.subheader(f"Auto-Generated Business Improvement Tips — {target_business}")
        st.caption(f"Generated via: **{recs['generator']}**")

        r1, r2, r3 = st.columns(3)
        with r1:
            st.markdown("### 🛠️ Operational Improvements")
            for tip in recs["operational_improvements"]:
                st.info(tip)
        with r2:
            st.markdown("### 📊 Trend-Based Recommendations")
            for tip in recs["trend_recommendations"]:
                st.warning(tip)
        with r3:
            st.markdown("### 🏁 Competitor Highlights")
            for tip in recs["competitor_highlights"]:
                st.success(tip)

        report_md = _build_markdown_report(target_business, target_df, insights, perf_meta)
        st.download_button(
            "Download Executive Insights Report (.md)",
            data=report_md.encode("utf-8"),
            file_name=f"{target_business.lower().replace(' ', '_')}_insights_report.md",
            mime="text/markdown",
        )

        with st.expander("Inspect Engineered LLM Prompt & Langflow Design"):
            st.markdown("**Recommendation Prompt Template Output**")
            st.code(recs["prompt_preview"], language="text")
            if LANGFLOW_PATH.exists():
                st.markdown("**Langflow Export (`langflow/reputation_analyzer_flow.json`)**")
                flow_json = json.loads(LANGFLOW_PATH.read_text(encoding="utf-8"))
                st.json(flow_json, expanded=False)

    with tab_bench:
        st.subheader("Competitive Benchmarking Across Local Businesses")
        bench_df = insights["competitor_benchmarks"]
        if len(bench_df) < 2:
            st.info(
                "Only one business is present in this dataset. Include a `business_name` column with "
                "nearby competitors (like the built-in sample dataset) to compare performance."
            )
        st.dataframe(bench_df, use_container_width=True, hide_index=True)

        b1, b2 = st.columns(2)
        with b1:
            fig_bench = px.bar(
                bench_df,
                x="business_name",
                y="avg_rating",
                color="business_name",
                text="avg_rating",
                title="Average Star Rating Comparison",
            )
            fig_bench.update_yaxes(range=[0, 5.4])
            fig_bench.update_layout(showlegend=False, height=340)
            st.plotly_chart(fig_bench, use_container_width=True)

        with b2:
            aspect_df = insights["aspect_matrix"]
            active_aspects = aspect_df[aspect_df["total_mentions"] > 0]
            fig_aspect = px.bar(
                active_aspects,
                x="theme",
                y="net_sentiment_score",
                color="business_name",
                barmode="group",
                title="Aspect-Level Net Sentiment Score (-100 to +100)",
            )
            fig_aspect.update_layout(height=340, xaxis_title="", yaxis_title="Net Sentiment Score")
            st.plotly_chart(fig_aspect, use_container_width=True)

    with tab_eval:
        eval_data = insights["evaluation"]
        st.subheader("Model Evaluation & Class Imbalance Monitoring")
        st.caption(f"Reference Labels: {eval_data['reference_source']} · Backend: `{perf_meta['backend_used']}`")

        e1, e2, e3, e4 = st.columns(4)
        e1.metric("Overall Accuracy", f"{eval_data['overall']['accuracy'] * 100:.1f}%")
        e2.metric("Overall Macro-F1", f"{eval_data['overall']['macro_f1']:.3f}")
        e3.metric(
            "Unseen Split Accuracy (Latest 30%)",
            f"{eval_data['unseen_holdout']['accuracy'] * 100:.1f}%",
        )
        e4.metric(
            "Unseen Split Macro-F1",
            f"{eval_data['unseen_holdout']['macro_f1']:.3f}",
        )

        imb = eval_data["class_imbalance"]
        if imb["is_imbalanced"]:
            st.warning(f"Class Imbalance Monitor: {imb['advisory']}")
        else:
            st.success(f"Class Imbalance Monitor: {imb['advisory']}")

        cm_col, cls_col = st.columns(2)
        with cm_col:
            labels = eval_data["overall"]["labels"]
            cm = eval_data["overall"]["confusion_matrix"]
            fig_cm = go.Figure(
                data=go.Heatmap(
                    z=cm,
                    x=[f"Pred: {label}" for label in labels],
                    y=[f"True: {label}" for label in labels],
                    text=cm,
                    texttemplate="%{text}",
                    colorscale="Blues",
                )
            )
            fig_cm.update_layout(title="Confusion Matrix (Overall)", height=340)
            st.plotly_chart(fig_cm, use_container_width=True)

        with cls_col:
            per_class_rows = [
                {"class": k, **v} for k, v in eval_data["overall"]["per_class"].items()
            ]
            st.markdown("**Per-Class Metrics**")
            st.dataframe(pd.DataFrame(per_class_rows), use_container_width=True, hide_index=True)
            st.markdown("**Preprocessing Quality Summary**")
            st.json(prep_stats)

        st.divider()
        st.subheader("Processed & Enriched Review Explorer")
        display_cols = [
            "parsed_date",
            "business_name",
            "user",
            "rating",
            "sentiment",
            "sentiment_confidence",
            "themes",
            "review_text",
        ]
        st.dataframe(
            enriched_df[display_cols].sort_values("parsed_date", ascending=False),
            use_container_width=True,
            hide_index=True,
        )

        d1, d2 = st.columns(2)
        d1.download_button(
            "Export Enriched Dataset (.csv)",
            data=dataframe_to_csv_bytes(enriched_df[display_cols]),
            file_name="enriched_google_maps_reviews.csv",
            mime="text/csv",
        )
        d2.download_button(
            "Export Enriched Dataset (.json)",
            data=dataframe_to_json_bytes(enriched_df[display_cols]),
            file_name="enriched_google_maps_reviews.json",
            mime="application/json",
        )


if __name__ == "__main__":
    main()
