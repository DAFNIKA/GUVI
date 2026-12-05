"""EcoType: Interactive Streamlit Application for Forest Cover Type Prediction."""

from __future__ import annotations

import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import pandas as pd
import streamlit as st

from src.config import (
    COVER_TYPE_INFO,
    MODEL_COMPARISON_CSV,
    RAW_FEATURE_COLS,
    SOIL_TYPE_LIST,
    SOIL_TYPE_MAP,
    VIS_DIR,
    WILDERNESS_AREA_MAP,
)
from src.inference import load_inference_artifacts, predict_cover_type

st.set_page_config(
    page_title="EcoType | Forest Cover Type Predictor",
    page_icon="🌲",
    layout="wide",
    initial_sidebar_state="expanded",
)

# Representative presets for quick interactive testing
SAMPLE_PRESETS = {
    "Custom / Default (Aspen Profile)": {
        "Elevation": 2596,
        "Aspect": 51,
        "Slope": 3,
        "Horizontal_Distance_To_Hydrology": 258,
        "Vertical_Distance_To_Hydrology": 0,
        "Horizontal_Distance_To_Roadways": 510,
        "Hillshade_9am": 221,
        "Hillshade_Noon": 232,
        "Hillshade_3pm": 148,
        "Horizontal_Distance_To_Fire_Points": 6279,
        "Wilderness_Area": 1,
        "Soil_Type": 29,
    },
    "Lodgepole Pine (Mid-Montane)": {
        "Elevation": 2804,
        "Aspect": 139,
        "Slope": 9,
        "Horizontal_Distance_To_Hydrology": 268,
        "Vertical_Distance_To_Hydrology": 65,
        "Horizontal_Distance_To_Roadways": 3180,
        "Hillshade_9am": 234,
        "Hillshade_Noon": 238,
        "Hillshade_3pm": 135,
        "Horizontal_Distance_To_Fire_Points": 6121,
        "Wilderness_Area": 1,
        "Soil_Type": 12,
    },
    "Spruce/Fir (Subalpine)": {
        "Elevation": 3180,
        "Aspect": 45,
        "Slope": 12,
        "Horizontal_Distance_To_Hydrology": 300,
        "Vertical_Distance_To_Hydrology": 42,
        "Horizontal_Distance_To_Roadways": 2400,
        "Hillshade_9am": 215,
        "Hillshade_Noon": 218,
        "Hillshade_3pm": 142,
        "Horizontal_Distance_To_Fire_Points": 2100,
        "Wilderness_Area": 3,
        "Soil_Type": 32,
    },
    "Cottonwood/Willow (Riparian)": {
        "Elevation": 2080,
        "Aspect": 180,
        "Slope": 10,
        "Horizontal_Distance_To_Hydrology": 60,
        "Vertical_Distance_To_Hydrology": 5,
        "Horizontal_Distance_To_Roadways": 450,
        "Hillshade_9am": 218,
        "Hillshade_Noon": 246,
        "Hillshade_3pm": 160,
        "Horizontal_Distance_To_Fire_Points": 750,
        "Wilderness_Area": 4,
        "Soil_Type": 1,
    },
    "Krummholz (Alpine Treeline)": {
        "Elevation": 3420,
        "Aspect": 90,
        "Slope": 16,
        "Horizontal_Distance_To_Hydrology": 210,
        "Vertical_Distance_To_Hydrology": 38,
        "Horizontal_Distance_To_Roadways": 1950,
        "Hillshade_9am": 240,
        "Hillshade_Noon": 225,
        "Hillshade_3pm": 115,
        "Horizontal_Distance_To_Fire_Points": 1600,
        "Wilderness_Area": 2,
        "Soil_Type": 39,
    },
}


@st.cache_resource
def get_artifacts():
    return load_inference_artifacts()


def init_session_defaults(preset_values: dict) -> None:
    for key, val in preset_values.items():
        if key not in st.session_state:
            st.session_state[key] = val


def apply_preset(preset_values: dict) -> None:
    for key, val in preset_values.items():
        st.session_state[key] = val


def main() -> None:
    try:
        artifacts = get_artifacts()
    except FileNotFoundError:
        st.error(
            "Model artifacts not found in `models/`. Please run `python run_pipeline.py` first."
        )
        st.stop()

    metadata = artifacts.get("metadata", {})
    init_session_defaults(SAMPLE_PRESETS["Custom / Default (Aspen Profile)"])

    # Sidebar
    with st.sidebar:
        st.title("🌲 EcoType ML")
        st.caption("Forest Cover Type Prediction Using Cartographic Variables")
        st.divider()
        if metadata:
            st.metric("Deployed Model", metadata.get("winner_model", "Best Model"))
            col_a, col_b = st.columns(2)
            col_a.metric("Test Accuracy", f"{metadata.get('test_accuracy', 0)*100:.2f}%")
            col_b.metric("Macro F1", f"{metadata.get('test_f1_macro', 0):.4f}")
            st.caption(
                f"Selected Features: {metadata.get('n_selected_features', '-')} / "
                f"{metadata.get('n_total_features', '-')}"
            )
        st.divider()
        st.subheader("Quick Sample Presets")
        selected_preset = st.selectbox("Load ecological profile:", list(SAMPLE_PRESETS.keys()))
        if st.button("Apply Sample Preset", use_container_width=True):
            apply_preset(SAMPLE_PRESETS[selected_preset])
            st.rerun()

    st.title("🌲 EcoType: Forest Cover Type Classification")
    st.markdown(
        "Predict dominant forest vegetation cover from terrain elevation, slope, aspect, "
        "hydrology proximity, solar hillshade indices, wilderness designation, and soil type."
    )

    tab_predict, tab_eda, tab_models = st.tabs(
        ["🔮 Real-Time Prediction", "📊 Exploratory Data Analysis", "🏆 Model Evaluation"]
    )

    # ------------------------------------------------------------------
    # TAB 1: Real-Time Prediction
    # ------------------------------------------------------------------
    with tab_predict:
        with st.form("prediction_form"):
            st.subheader("Terrain & Cartographic Input Features")

            col1, col2, col3 = st.columns(3)

            with col1:
                st.markdown("**Topography**")
                elevation = st.number_input(
                    "Elevation (meters)",
                    min_value=1500,
                    max_value=4500,
                    value=int(st.session_state["Elevation"]),
                    step=10,
                    help="Height above sea level in meters (dataset range: 1863–3849 m).",
                )
                aspect = st.number_input(
                    "Aspect (degrees 0–360)",
                    min_value=0,
                    max_value=360,
                    value=int(st.session_state["Aspect"]),
                    step=5,
                    help="Compass direction the slope faces (0=North, 90=East, 180=South, 270=West).",
                )
                slope = st.number_input(
                    "Slope (degrees)",
                    min_value=0,
                    max_value=75,
                    value=int(st.session_state["Slope"]),
                    step=1,
                    help="Terrain steepness in degrees (dataset range: 0–61°).",
                )

                st.markdown("**Categorical Classifications**")
                wilderness_options = list(WILDERNESS_AREA_MAP.keys())
                wilderness_area = st.selectbox(
                    "Wilderness Area",
                    options=wilderness_options,
                    index=wilderness_options.index(int(st.session_state["Wilderness_Area"])),
                    format_func=lambda x: WILDERNESS_AREA_MAP[x],
                )
                soil_type = st.selectbox(
                    "Soil Type",
                    options=SOIL_TYPE_LIST,
                    index=SOIL_TYPE_LIST.index(int(st.session_state["Soil_Type"])),
                    format_func=lambda x: SOIL_TYPE_MAP.get(x, f"Soil Type {x}"),
                )

            with col2:
                st.markdown("**Hydrology & Proximity (meters)**")
                horiz_hydro = st.number_input(
                    "Horizontal Distance to Hydrology (m)",
                    min_value=0,
                    max_value=2000,
                    value=int(st.session_state["Horizontal_Distance_To_Hydrology"]),
                    step=10,
                )
                vert_hydro = st.number_input(
                    "Vertical Distance to Hydrology (m)",
                    min_value=-250,
                    max_value=700,
                    value=int(st.session_state["Vertical_Distance_To_Hydrology"]),
                    step=5,
                    help="Negative values indicate location is below nearest surface water level.",
                )
                horiz_road = st.number_input(
                    "Horizontal Distance to Roadways (m)",
                    min_value=0,
                    max_value=8000,
                    value=int(st.session_state["Horizontal_Distance_To_Roadways"]),
                    step=50,
                )
                horiz_fire = st.number_input(
                    "Horizontal Distance to Fire Points (m)",
                    min_value=0,
                    max_value=8000,
                    value=int(st.session_state["Horizontal_Distance_To_Fire_Points"]),
                    step=50,
                )

            with col3:
                st.markdown("**Solar Illumination (0–255)**")
                hill_9am = st.slider(
                    "Hillshade 9:00 AM",
                    min_value=0,
                    max_value=255,
                    value=int(st.session_state["Hillshade_9am"]),
                )
                hill_noon = st.slider(
                    "Hillshade 12:00 PM (Noon)",
                    min_value=0,
                    max_value=255,
                    value=int(st.session_state["Hillshade_Noon"]),
                )
                hill_3pm = st.slider(
                    "Hillshade 3:00 PM",
                    min_value=0,
                    max_value=255,
                    value=int(st.session_state["Hillshade_3pm"]),
                )

            submitted = st.form_submit_button(
                "🌲 Predict Forest Cover Type", type="primary", use_container_width=True
            )

        if submitted:
            user_payload = {
                "Elevation": elevation,
                "Aspect": aspect,
                "Slope": slope,
                "Horizontal_Distance_To_Hydrology": horiz_hydro,
                "Vertical_Distance_To_Hydrology": vert_hydro,
                "Horizontal_Distance_To_Roadways": horiz_road,
                "Hillshade_9am": hill_9am,
                "Hillshade_Noon": hill_noon,
                "Hillshade_3pm": hill_3pm,
                "Horizontal_Distance_To_Fire_Points": horiz_fire,
                "Wilderness_Area": wilderness_area,
                "Soil_Type": soil_type,
            }
            apply_preset(user_payload)
            result = predict_cover_type(user_payload, artifacts)
            pred_label = result["predicted_label"]
            probs = result["probabilities"]
            top_conf = probs.get(pred_label, 1.0)

            st.divider()
            res_col1, res_col2 = st.columns([1.1, 1.4])
            with res_col1:
                st.success(f"### Predicted Cover Type: **{pred_label}**")
                st.metric("Prediction Confidence", f"{top_conf * 100:.2f}%")
                st.caption(
                    f"Encoded Class ID: `{result['predicted_encoded']}` → "
                    f"Inverse-Transformed Label: `{pred_label}`"
                )
                st.info(COVER_TYPE_INFO.get(pred_label, "Forest cover classification result."))

            with res_col2:
                st.markdown("**Class Probability Distribution**")
                prob_df = pd.DataFrame(
                    {
                        "Cover Type": list(probs.keys()),
                        "Probability (%)": [round(p * 100, 2) for p in probs.values()],
                    }
                )
                st.bar_chart(prob_df.set_index("Cover Type"), color="#2a9d8f")
                st.dataframe(prob_df, use_container_width=True, hide_index=True)

        st.divider()
        with st.expander("📂 Batch CSV Prediction (Optional)"):
            st.write(
                "Upload a CSV file containing the 12 feature columns to generate batch predictions."
            )
            uploaded = st.file_uploader("Upload CSV", type=["csv"])
            if uploaded is not None:
                batch_df = pd.read_csv(uploaded)
                missing_cols = set(RAW_FEATURE_COLS) - set(batch_df.columns)
                if missing_cols:
                    st.error(f"Uploaded CSV is missing columns: {sorted(missing_cols)}")
                else:
                    preds = []
                    for _, row in batch_df[RAW_FEATURE_COLS].iterrows():
                        preds.append(predict_cover_type(row.to_dict(), artifacts)["predicted_label"])
                    out_df = batch_df.copy()
                    out_df["Predicted_Cover_Type"] = preds
                    st.dataframe(out_df.head(50), use_container_width=True)
                    st.download_button(
                        "Download Predictions CSV",
                        data=out_df.to_csv(index=False).encode("utf-8"),
                        file_name="ecotype_predictions.csv",
                        mime="text/csv",
                    )

    # ------------------------------------------------------------------
    # TAB 2: Exploratory Data Analysis
    # ------------------------------------------------------------------
    with tab_eda:
        st.subheader("Exploratory Data Analysis & Preprocessing Visualizations")
        eda_plots = [
            ("Class Imbalance & Resampling", VIS_DIR / "01_class_distribution.png"),
            ("Univariate Numeric Distributions", VIS_DIR / "02_feature_distributions.png"),
            ("Skewness Before vs. After Transformation", VIS_DIR / "03_skewness_comparison.png"),
            ("Bivariate Feature Boxplots by Cover Type", VIS_DIR / "04_boxplots_by_cover_type.png"),
            ("Correlation Heatmap (Raw & Engineered Features)", VIS_DIR / "05_correlation_heatmap.png"),
            ("Wilderness Area & Soil Type Relationships", VIS_DIR / "06_categorical_relationships.png"),
        ]
        for title, img_path in eda_plots:
            if img_path.exists():
                st.markdown(f"#### {title}")
                st.image(str(img_path), use_container_width=True)

    # ------------------------------------------------------------------
    # TAB 3: Model Comparison & Evaluation
    # ------------------------------------------------------------------
    with tab_models:
        st.subheader("Classification Model Comparison & Tuning Results")
        if MODEL_COMPARISON_CSV.exists():
            comp_df = pd.read_csv(MODEL_COMPARISON_CSV)
            st.dataframe(comp_df, use_container_width=True, hide_index=True)

        eval_plots = [
            ("Top Feature Importances & Selection Cutoff", VIS_DIR / "07_feature_importance.png"),
            ("Multi-Model Performance Comparison", VIS_DIR / "08_model_comparison.png"),
            ("Best Model Confusion Matrix (Hold-out Test Set)", VIS_DIR / "09_best_model_confusion_matrix.png"),
        ]
        for title, img_path in eval_plots:
            if img_path.exists():
                st.markdown(f"#### {title}")
                st.image(str(img_path), use_container_width=True)


if __name__ == "__main__":
    main()
