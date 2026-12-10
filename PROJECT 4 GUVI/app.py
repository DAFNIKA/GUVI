"""
Diamond Dynamics: Price Prediction & Market Segmentation
Interactive Streamlit Web Application
"""

import os
import pickle
import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

st.set_page_config(
    page_title="Diamond Dynamics | Price & Segment Predictor",
    page_icon="💎",
    layout="wide",
    initial_sidebar_state="expanded",
)

# Subtle dark/luxury styling enhancements
st.markdown(
    """
    <style>
    .metric-card {
        background: linear-gradient(135deg, #1e293b 0%, #0f172a 100%);
        border: 1px solid #334155;
        border-radius: 12px;
        padding: 1.1rem 1.3rem;
        color: #f8fafc;
        margin-bottom: 0.75rem;
    }
    .metric-title {
        font-size: 0.85rem;
        color: #94a3b8;
        text-transform: uppercase;
        letter-spacing: 0.05em;
        margin-bottom: 0.25rem;
    }
    .metric-value {
        font-size: 1.85rem;
        font-weight: 700;
        color: #38bdf8;
    }
    .segment-value {
        font-size: 1.45rem;
        font-weight: 700;
        color: #34d399;
    }
    </style>
    """,
    unsafe_allow_html=True,
)


def format_inr(amount: float) -> str:
    """Format a number in Indian Rupee (lakhs/crores) comma grouping."""
    amount_int = int(round(amount))
    s = str(abs(amount_int))
    if len(s) <= 3:
        formatted = s
    else:
        last3 = s[-3:]
        rest = s[:-3]
        groups = []
        while len(rest) > 2:
            groups.append(rest[-2:])
            rest = rest[:-2]
        if rest:
            groups.append(rest)
        formatted = ",".join(reversed(groups)) + "," + last3
    sign = "-" if amount_int < 0 else ""
    return f"{sign}₹{formatted}"


@st.cache_resource
def load_artifacts():
    with open("models/best_regression_model.pkl", "rb") as f:
        reg_bundle = pickle.load(f)
    with open("models/best_clustering_model.pkl", "rb") as f:
        clust_bundle = pickle.load(f)
    comp_df = (
        pd.read_csv("models/model_comparison.csv")
        if os.path.exists("models/model_comparison.csv")
        else pd.DataFrame()
    )
    k_scores_df = (
        pd.read_csv("models/clustering_k_scores.csv")
        if os.path.exists("models/clustering_k_scores.csv")
        else pd.DataFrame()
    )
    return reg_bundle, clust_bundle, comp_df, k_scores_df


def build_feature_row(
    carat: float,
    x: float,
    y: float,
    z: float,
    cut: str,
    color: str,
    clarity: str,
    depth: float,
    table: float,
    reg_bundle: dict,
) -> pd.DataFrame:
    volume = x * y * z
    dim_ratio = (x + y) / (2.0 * max(z, 1e-4))
    if carat < 0.5:
        carat_cat = "Light"
    elif carat <= 1.5:
        carat_cat = "Medium"
    else:
        carat_cat = "Heavy"

    row = {
        "carat": carat,
        "carat_log": np.log1p(carat),
        "x": x,
        "y": y,
        "z": z,
        "x_log": np.log1p(x),
        "y_log": np.log1p(y),
        "z_log": np.log1p(z),
        "Volume": volume,
        "Volume_log": np.log1p(volume),
        "Dimension_Ratio": dim_ratio,
        "depth": depth,
        "table": table,
        "cut_enc": reg_bundle["cut_map"][cut],
        "color_enc": reg_bundle["color_map"][color],
        "clarity_enc": reg_bundle["clarity_map"][clarity],
        "Carat_Category_enc": reg_bundle["carat_cat_map"][carat_cat],
    }
    return pd.DataFrame([row])


def predict_price_inr(feat_df: pd.DataFrame, reg_bundle: dict) -> float:
    X_in = feat_df[reg_bundle["features"]]
    if reg_bundle["uses_scaler"]:
        X_in = reg_bundle["scaler"].transform(X_in)
    raw_pred = float(reg_bundle["model"].predict(X_in)[0])
    if reg_bundle["uses_log_target"]:
        raw_pred = float(np.expm1(np.clip(raw_pred, 0.0, reg_bundle["max_y_log"])))
    return max(0.0, raw_pred)


def predict_cluster_info(feat_df: pd.DataFrame, clust_bundle: dict) -> dict:
    X_cl = feat_df[clust_bundle["features"]]
    X_cl_sc = clust_bundle["scaler"].transform(X_cl)
    cluster_id = int(clust_bundle["model"].predict(X_cl_sc)[0])
    pca_2d_pt = clust_bundle["pca_2d"].transform(X_cl_sc)[0]
    pca_3d_pt = clust_bundle["pca_3d"].transform(X_cl_sc)[0]
    return {
        "cluster_id": cluster_id,
        "cluster_name": clust_bundle["cluster_name_map"][cluster_id],
        "cluster_desc": clust_bundle["cluster_desc_map"][cluster_id],
        "pca_2d": pca_2d_pt,
        "pca_3d": pca_3d_pt,
    }


def main():
    reg_bundle, clust_bundle, comp_df, k_scores_df = load_artifacts()

    st.title("💎 Diamond Dynamics: Price Prediction & Market Segmentation")
    st.caption(
        f"Powered by **{reg_bundle['model_name']}** (R² = {reg_bundle['metrics']['R2']:.4f}) "
        f"& **K-Means Clustering** (k = {clust_bundle['optimal_k']}, Silhouette = {clust_bundle['silhouette']:.4f})"
    )

    # Preset buttons in sidebar
    st.sidebar.header("⚡ Quick Diamond Presets")
    if "preset" not in st.session_state:
        st.session_state.preset = {
            "carat": 0.90,
            "x": 6.20,
            "y": 6.23,
            "z": 3.84,
            "cut": "Ideal",
            "color": "G",
            "clarity": "VS2",
            "table": 57.0,
        }

    col_p1, col_p2, col_p3 = st.sidebar.columns(3)
    if col_p1.button("Budget\n0.35ct", use_container_width=True):
        st.session_state.preset = {
            "carat": 0.35, "x": 4.52, "y": 4.55, "z": 2.79,
            "cut": "Ideal", "color": "F", "clarity": "VVS2", "table": 56.0,
        }
    if col_p2.button("Balanced\n0.95ct", use_container_width=True):
        st.session_state.preset = {
            "carat": 0.95, "x": 6.30, "y": 6.33, "z": 3.90,
            "cut": "Premium", "color": "G", "clarity": "VS1", "table": 58.0,
        }
    if col_p3.button("Luxury\n1.85ct", use_container_width=True):
        st.session_state.preset = {
            "carat": 1.85, "x": 7.88, "y": 7.91, "z": 4.86,
            "cut": "Ideal", "color": "D", "clarity": "IF", "table": 57.0,
        }

    st.sidebar.markdown("---")
    st.sidebar.markdown(
        "**Attribute Guide**\n"
        "- **Cut:** Fair → Ideal\n"
        "- **Color:** D (Best) → J (Worst)\n"
        "- **Clarity:** IF (Best) → I1 (Worst)\n"
        f"- **FX Rate:** 1 USD = ₹{reg_bundle['usd_to_inr']:.0f}"
    )

    tab_predict, tab_insights = st.tabs(["🔮 Price & Segment Predictor", "📊 Model & Cluster Benchmarks"])

    with tab_predict:
        st.subheader("Diamond Attributes Input")
        p = st.session_state.preset

        c1, c2, c3, c4 = st.columns(4)
        carat = c1.number_input("Carat Weight", min_value=0.10, max_value=6.00, value=float(p["carat"]), step=0.05)
        x = c2.number_input("Length x (mm)", min_value=1.00, max_value=15.00, value=float(p["x"]), step=0.05)
        y = c3.number_input("Width y (mm)", min_value=1.00, max_value=15.00, value=float(p["y"]), step=0.05)
        z = c4.number_input("Depth z (mm)", min_value=1.00, max_value=10.00, value=float(p["z"]), step=0.05)

        c5, c6, c7 = st.columns(3)
        cut_options = ["Fair", "Good", "Very Good", "Premium", "Ideal"]
        color_options = ["D", "E", "F", "G", "H", "I", "J"]
        clarity_options = ["IF", "VVS1", "VVS2", "VS1", "VS2", "SI1", "SI2", "I1"]

        cut = c5.selectbox("Cut Quality", cut_options, index=cut_options.index(p["cut"]))
        color = c6.selectbox("Color Grade", color_options, index=color_options.index(p["color"]))
        clarity = c7.selectbox("Clarity Grade", clarity_options, index=clarity_options.index(p["clarity"]))

        computed_depth = round((z / ((x + y) / 2.0)) * 100.0, 2)
        with st.expander("⚙️ Derived & Optional Proportions (Auto-computed from x, y, z)"):
            ec1, ec2, ec3 = st.columns(3)
            depth = ec1.number_input("Total Depth (%)", min_value=45.0, max_value=75.0, value=float(np.clip(computed_depth, 45.0, 75.0)), step=0.1)
            table = ec2.number_input("Table Width (%)", min_value=45.0, max_value=75.0, value=float(p["table"]), step=0.5)
            ec3.metric("Estimated Volume (mm³)", f"{x * y * z:.2f}")

        feat_df = build_feature_row(carat, x, y, z, cut, color, clarity, depth, table, reg_bundle)

        # Action Buttons as requested in specification
        b1, b2, b3 = st.columns(3)
        btn_price = b1.button("💰 Predict Price", type="primary", use_container_width=True)
        btn_cluster = b2.button("🎯 Predict Cluster", type="primary", use_container_width=True)
        btn_both = b3.button("✨ Predict Both", use_container_width=True)

        if "show_price" not in st.session_state:
            st.session_state.show_price = True
        if "show_cluster" not in st.session_state:
            st.session_state.show_cluster = True

        if btn_price:
            st.session_state.show_price = True
        if btn_cluster:
            st.session_state.show_cluster = True
        if btn_both:
            st.session_state.show_price = True
            st.session_state.show_cluster = True

        st.markdown("---")
        res_col1, res_col2 = st.columns(2)

        with res_col1:
            st.markdown("### 1️⃣ Price Prediction Module")
            if st.session_state.show_price:
                pred_inr = predict_price_inr(feat_df, reg_bundle)
                pred_usd = pred_inr / reg_bundle["usd_to_inr"]
                price_per_carat_inr = pred_inr / max(carat, 1e-4)

                st.markdown(
                    f"""
                    <div class="metric-card">
                        <div class="metric-title">Predicted Diamond Price (INR)</div>
                        <div class="metric-value">{format_inr(pred_inr)}</div>
                    </div>
                    """,
                    unsafe_allow_html=True,
                )
                m1, m2, m3 = st.columns(3)
                m1.metric("USD Equivalent", f"${pred_usd:,.0f}")
                m2.metric("Price / Carat", f"{format_inr(price_per_carat_inr)}/ct")
                m3.metric("Carat Tier", "Light" if carat < 0.5 else ("Medium" if carat <= 1.5 else "Heavy"))

        with res_col2:
            st.markdown("### 2️⃣ Market Segment Prediction (Clustering)")
            if st.session_state.show_cluster:
                cl_info = predict_cluster_info(feat_df, clust_bundle)
                st.markdown(
                    f"""
                    <div class="metric-card">
                        <div class="metric-title">Cluster #{cl_info['cluster_id']} Market Segment</div>
                        <div class="segment-value">{cl_info['cluster_name']}</div>
                    </div>
                    """,
                    unsafe_allow_html=True,
                )
                st.info(cl_info["cluster_desc"])

                prof_row = clust_bundle["cluster_profiles"]
                match_row = prof_row[prof_row["cluster"] == cl_info["cluster_id"]].iloc[0]
                s1, s2, s3 = st.columns(3)
                s1.metric("Segment Avg Carat", f"{match_row['avg_carat']:.2f} ct")
                s2.metric("Segment Avg Price", format_inr(match_row["avg_price_inr"]))
                s3.metric("Dominant Cut", str(match_row["top_cut"]))

        # Visual Insights: Interactive PCA projection with user diamond overlay
        if st.session_state.show_cluster:
            cl_info = predict_cluster_info(feat_df, clust_bundle)
            sample_df = clust_bundle["pca_sample"]

            st.markdown("### 🧭 Visual Insights: Your Diamond in the Market Landscape (PCA)")
            v1, v2 = st.columns(2)

            with v1:
                fig_2d = px.scatter(
                    sample_df,
                    x="pca1",
                    y="pca2",
                    color="cluster_name",
                    hover_data=["carat", "cut"],
                    opacity=0.55,
                    title="2D PCA Market Segments",
                    labels={
                        "pca1": f"PC1 ({clust_bundle['pca_2d_var_ratio'][0]*100:.1f}%)",
                        "pca2": f"PC2 ({clust_bundle['pca_2d_var_ratio'][1]*100:.1f}%)",
                        "cluster_name": "Segment",
                    },
                )
                fig_2d.add_trace(
                    go.Scatter(
                        x=[cl_info["pca_2d"][0]],
                        y=[cl_info["pca_2d"][1]],
                        mode="markers+text",
                        marker=dict(size=18, color="#facc15", symbol="star", line=dict(width=2, color="black")),
                        text=["Your Diamond"],
                        textposition="top center",
                        name="Your Input",
                    )
                )
                fig_2d.update_layout(height=430, legend=dict(orientation="h", y=-0.2))
                st.plotly_chart(fig_2d, use_container_width=True)

            with v2:
                fig_3d = px.scatter_3d(
                    sample_df,
                    x="pca3_1",
                    y="pca3_2",
                    z="pca3_3",
                    color="cluster_name",
                    opacity=0.5,
                    title="3D PCA Market Segments",
                    labels={"pca3_1": "PC1", "pca3_2": "PC2", "pca3_3": "PC3", "cluster_name": "Segment"},
                )
                fig_3d.add_trace(
                    go.Scatter3d(
                        x=[cl_info["pca_3d"][0]],
                        y=[cl_info["pca_3d"][1]],
                        z=[cl_info["pca_3d"][2]],
                        mode="markers",
                        marker=dict(size=10, color="#facc15", symbol="diamond", line=dict(width=2, color="black")),
                        name="Your Input",
                    )
                )
                fig_3d.update_layout(height=430, legend=dict(orientation="h", y=-0.1))
                st.plotly_chart(fig_3d, use_container_width=True)

    with tab_insights:
        st.subheader("Regression Model Performance Comparison (Test Set)")
        if not comp_df.empty:
            disp_df = comp_df.copy()
            st.dataframe(
                disp_df.style.format({"MAE": "₹{:,.2f}", "MSE": "{:,.0f}", "RMSE": "₹{:,.2f}", "R2": "{:.5f}"}),
                use_container_width=True,
            )
            bc1, bc2 = st.columns(2)
            with bc1:
                fig_r2 = px.bar(comp_df, x="R2", y="Model", orientation="h", title="R² Score by Model", color="R2")
                fig_r2.update_xaxes(range=[0.94, 1.0])
                st.plotly_chart(fig_r2, use_container_width=True)
            with bc2:
                fig_rmse = px.bar(comp_df, x="RMSE", y="Model", orientation="h", title="RMSE (INR) by Model", color="RMSE")
                st.plotly_chart(fig_rmse, use_container_width=True)

        st.markdown("---")
        st.subheader("Clustering Segment Profiles & K-Selection Metrics")
        prof = clust_bundle["cluster_profiles"][
            ["cluster", "cluster_name", "count", "avg_carat", "avg_price_inr", "avg_price_per_carat", "top_cut", "top_clarity"]
        ].copy()
        st.dataframe(
            prof.style.format({
                "count": "{:,}",
                "avg_carat": "{:.2f}",
                "avg_price_inr": "₹{:,.0f}",
                "avg_price_per_carat": "₹{:,.0f}",
            }),
            use_container_width=True,
        )

        if not k_scores_df.empty:
            kc1, kc2 = st.columns(2)
            with kc1:
                fig_elb = px.line(k_scores_df, x="k", y="inertia", markers=True, title="Elbow Method (Inertia vs k)")
                st.plotly_chart(fig_elb, use_container_width=True)
            with kc2:
                fig_sil = px.line(k_scores_df, x="k", y="silhouette", markers=True, title="Silhouette Score vs k")
                st.plotly_chart(fig_sil, use_container_width=True)


if __name__ == "__main__":
    main()
