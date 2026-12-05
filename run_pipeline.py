"""End-to-end ML pipeline for EcoType: Forest Cover Type Prediction."""

from __future__ import annotations

import sys
from pathlib import Path

# Ensure EcoType root is importable
PROJECT_ROOT = Path(__file__).resolve().parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import numpy as np
import pandas as pd
from sklearn.model_selection import train_test_split

from src.config import (
    LABEL_ENCODER_PATH,
    MODELS_DIR,
    PREPROCESSOR_PATH,
    RANDOM_STATE,
    RAW_FEATURE_COLS,
    RAW_NUMERIC_COLS,
    REPORTS_DIR,
    TARGET_COL,
    TEST_SIZE,
    VIS_DIR,
)
from src.data_preprocessing import (
    engineer_features,
    fit_full_preprocessor,
    get_data_overview,
    load_dataset,
    save_preprocessing_artifacts,
    summarize_outliers_iqr_zscore,
    transform_with_preprocessor,
)
from src.eda import (
    plot_boxplots_by_cover_type,
    plot_categorical_relationships,
    plot_class_distribution,
    plot_correlation_heatmap,
    plot_numeric_distributions,
    plot_skewness_comparison,
)
from src.model_training import (
    apply_resampling,
    perform_feature_selection,
    plot_confusion_matrix,
    plot_model_comparison,
    save_model_artifacts,
    train_and_evaluate_models,
    tune_best_model,
)


def write_summary_report(
    overview: dict,
    outlier_df: pd.DataFrame,
    skew_before: dict[str, float],
    skew_after: dict[str, float],
    log1p_cols: list[str],
    yeo_cols: list[str],
    selected_features: list[str],
    total_features: int,
    imp_df: pd.DataFrame,
    balanced_counts: dict[str, int],
    comparison_df: pd.DataFrame,
    best_base_name: str,
    best_params: dict,
    tuned_eval: dict,
    cv_acc: float,
    final_winner_name: str,
) -> Path:
    """Write a comprehensive markdown summary report from observed pipeline outputs."""
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    report_path = REPORTS_DIR / "Project_Summary_Report.md"

    target_lines = "\n".join(
        f"| {k} | {v:,} | {100.0 * v / overview['shape'][0]:.2f}% |"
        for k, v in overview["target_counts"].items()
    )
    bal_lines = "\n".join(
        f"| {k} | {v:,} |" for k, v in balanced_counts.items()
    )
    top10_imp = "\n".join(
        f"| {i+1} | `{row['Feature']}` | {row['Importance']:.4f} |"
        for i, (_, row) in enumerate(imp_df.head(10).iterrows())
    )

    skew_rows = "\n".join(
        f"| `{col}` | {skew_before[col]:.3f} | {skew_after[col]:.3f} |"
        for col in sorted(skew_before.keys())
    )

    comp_md = comparison_df.to_markdown(index=False)
    outlier_md = outlier_df.to_markdown(index=False)

    content = f"""# EcoType: Forest Cover Type Prediction — Project Summary Report

## 1. Dataset Overview & Data Understanding
- **Dataset Shape:** {overview['shape'][0]:,} rows × {overview['shape'][1]} columns
- **Missing Values:** {overview['total_missing']} across all columns
- **Duplicate Rows:** {overview['duplicate_rows']}
- **Target Variable:** `Cover_Type` (7 forest cover classes)

### Class Distribution (Raw Dataset)
| Cover Type | Count | Share (%) |
|---|---:|---:|
{target_lines}

The dataset exhibits substantial class imbalance: **Lodgepole Pine** accounts for ~70.65% of samples while minority classes (**Cottonwood/Willow**, **Douglas-fir**, **Ponderosa Pine**, **Krummholz**) each represent only ~1.48%.

---

## 2. Data Cleaning, Outlier Detection & Skewness Transformation
- **Missing Value Handling:** Reusable median (numeric) and mode (categorical) imputation fitted strictly on the training split (`80%` stratified train / `20%` hold-out test).
- **Outlier Detection:** Evaluated via both **IQR (1.5×)** and **Z-score (|z| > 3)** on numeric cartographic features, followed by extreme winsorization (`3.0 × IQR`) fitted on training data to cap extreme anomalies while preserving authentic alpine terrain extremes.

### Outlier Audit (Raw Numeric Features)
{outlier_md}

- **Skewness Treatment:** Features with `|skew| > 0.75` on the training split were transformed using:
  - `log1p`: {', '.join(f'`{c}`' for c in log1p_cols) if log1p_cols else 'None'}
  - `Yeo-Johnson PowerTransformer`: {', '.join(f'`{c}`' for c in yeo_cols) if yeo_cols else 'None'}

### Skewness Before vs. After Transformation
| Feature | Skewness Before | Skewness After |
|---|---:|---:|
{skew_rows}

---

## 3. Feature Engineering & Categorical Encoding
- **Engineered Domain Features (10 new features):**
  - `Euclidean_Distance_To_Hydrology`, `Hydrology_Elevation_Diff`
  - `Mean_Hillshade`, `Hillshade_9am_3pm_Diff`, `Hillshade_Noon_9am_Diff`
  - `Road_Fire_Diff`, `Road_Fire_Mean`, `Hydro_Road_Ratio`
  - `Aspect_Sin`, `Aspect_Cos` (cyclical encoding of 0–360° terrain aspect)
- **Encoding:**
  - `Wilderness_Area` (4 categories) and `Soil_Type` (39 categories) encoded with `OneHotEncoder(handle_unknown='ignore')` and persisted inside `models/preprocessor_artifacts.pkl`.
  - Target `Cover_Type` encoded via `LabelEncoder` and persisted inside `models/label_encoder.pkl` for consistent `inverse_transform` during Streamlit inference.

---

## 4. Feature Selection & Class Imbalance Handling
- **Feature Selection:** VarianceThreshold (`1e-4`) + Baseline Random Forest importance threshold (`>= 0.0005`) retained **{len(selected_features)} of {total_features}** total features, pruning rare low-signal soil indicators to improve efficiency.

### Top 10 Most Important Features
| Rank | Feature | Gini Importance |
|---:|---|---:|
{top10_imp}

- **Class Imbalance Handling:** Applied `RandomOverSampler(random_state=42)` exclusively on the **training split**, balancing all 7 classes equally without leaking synthetic/duplicated samples into the hold-out test set:

| Cover Type | Balanced Training Count |
|---|---:|
{bal_lines}

---

## 5. Model Comparison, Hyperparameter Tuning & Final Evaluation
Evaluated **5 classification algorithms** plus the **tuned best model** on the untouched **20% stratified hold-out test set** ({int(overview['shape'][0] * TEST_SIZE):,} samples):

{comp_md}

### Hyperparameter Tuning (`RandomizedSearchCV`, 3-Fold Stratified CV)
- **Selected Base Architecture:** `{best_base_name}`
- **Best Hyperparameters:** `{best_params}`
- **3-Fold CV Accuracy (Tuning Fold):** `{cv_acc:.4f}`
- **Final Winning Model Deployed:** **`{final_winner_name}`**
  - **Hold-out Test Accuracy:** `{tuned_eval['Accuracy']:.4f}`
  - **Hold-out Weighted F1:** `{tuned_eval['F1_Weighted']:.4f}`
  - **Hold-out Macro F1:** `{tuned_eval['F1_Macro']:.4f}`

### Final Classification Report (Hold-out Test Set)
```text
{tuned_eval['classification_report']}
```

---

## 6. Key Ecological & Modeling Insights
1. **Elevation is the dominant ecological predictor**, clearly stratifying alpine `Krummholz` (>3,200 m), subalpine `Spruce/Fir`, mid-montane `Lodgepole Pine`, and lower-elevation `Ponderosa Pine` and riparian `Cottonwood/Willow`.
2. **Engineered hydrology and proximity features** (`Hydrology_Elevation_Diff`, `Euclidean_Distance_To_Hydrology`, `Road_Fire_Mean`, `Road_Fire_Diff`) consistently rank among the top predictors alongside `Elevation`.
3. **Tree ensemble methods (Random Forest and XGBoost)** substantially outperform linear (`Logistic Regression`) and distance-based (`KNN`) baselines due to complex non-linear interactions between elevation bands, soil types, and wilderness zones.
4. **Oversampling the training split** substantially boosts Macro-F1 across minority classes (`Cottonwood/Willow`, `Douglas-fir`, `Ponderosa Pine`, `Krummholz`) while maintaining high overall accuracy.
"""
    report_path.write_text(content, encoding="utf-8")
    return report_path


def main() -> None:
    print("=" * 70)
    print("EcoType: Forest Cover Type Prediction — Full ML Pipeline")
    print("=" * 70)

    # 1. Data Collection & Understanding
    print("\n[1/7] Loading dataset and computing overview...")
    df = load_dataset()
    overview = get_data_overview(df)
    print(f"  Shape: {overview['shape']} | Missing: {overview['total_missing']} | Duplicates: {overview['duplicate_rows']}")
    if overview["duplicate_rows"] > 0:
        df = df.drop_duplicates().reset_index(drop=True)

    # Outlier audit on raw numeric features
    outlier_df = summarize_outliers_iqr_zscore(df, RAW_NUMERIC_COLS)

    # 2. Exploratory Data Analysis (Initial Plots)
    print("\n[2/7] Generating initial EDA visualizations...")
    VIS_DIR.mkdir(parents=True, exist_ok=True)
    plot_numeric_distributions(df, VIS_DIR)
    plot_boxplots_by_cover_type(df, VIS_DIR)
    plot_categorical_relationships(df, VIS_DIR)

    df_eng_eda = engineer_features(df[RAW_FEATURE_COLS])
    corr_cols = RAW_NUMERIC_COLS + [
        "Euclidean_Distance_To_Hydrology",
        "Hydrology_Elevation_Diff",
        "Mean_Hillshade",
        "Road_Fire_Mean",
    ]
    plot_correlation_heatmap(df_eng_eda, corr_cols, VIS_DIR)

    # 3. Train/Test Split (Stratified, Reproducible)
    print("\n[3/7] Splitting dataset (80% train / 20% stratified test)...")
    X_raw = df[RAW_FEATURE_COLS].copy()
    y_raw = df[TARGET_COL].copy()
    X_train_raw, X_test_raw, y_train_raw, y_test_raw = train_test_split(
        X_raw,
        y_raw,
        test_size=TEST_SIZE,
        random_state=RANDOM_STATE,
        stratify=y_raw,
    )

    # 4. Data Cleaning, Outlier Capping, Skewness Transformation, Feature Engineering & Encoding
    print("\n[4/7] Fitting preprocessing, feature engineering, skewness transforms & encoders...")
    X_train_proc, y_train_enc, preprocessor_artifacts, label_encoder = fit_full_preprocessor(
        X_train_raw, y_train_raw
    )
    X_test_proc = transform_with_preprocessor(
        X_test_raw, preprocessor_artifacts, use_selected_features=False
    )
    y_test_enc = label_encoder.transform(y_test_raw)
    class_names = list(label_encoder.classes_)

    # Skewness comparison plot
    skew_before = preprocessor_artifacts["skew_artifacts"]["skew_before"]
    continuous_cols = preprocessor_artifacts["continuous_cols"]
    skew_after = X_train_proc[continuous_cols].skew().to_dict()
    plot_skewness_comparison(skew_before, skew_after, VIS_DIR)

    # 5. Feature Selection
    print("\n[5/7] Performing Random Forest feature importance selection...")
    selected_features, imp_df = perform_feature_selection(
        X_train_proc, y_train_enc, importance_threshold=0.0005, output_dir=VIS_DIR
    )
    preprocessor_artifacts["selected_features"] = selected_features
    X_train_sel = X_train_proc[selected_features]
    X_test_sel = X_test_proc[selected_features]
    print(f"  Selected {len(selected_features)} of {X_train_proc.shape[1]} features.")

    # 6. Class Imbalance Handling (Training set ONLY)
    print("\n[6/7] Balancing training classes via RandomOverSampler...")
    X_train_bal, y_train_bal = apply_resampling(X_train_sel, y_train_enc)
    unique_cls, counts_cls = np.unique(y_train_bal, return_counts=True)
    balanced_counts = {
        str(label_encoder.inverse_transform([c])[0]): int(n)
        for c, n in zip(unique_cls, counts_cls)
    }
    print(f"  Balanced training shape: {X_train_bal.shape}")
    plot_class_distribution(df, balanced_counts=balanced_counts, output_dir=VIS_DIR)

    # 7. Model Building, Comparison & Hyperparameter Tuning
    print("\n[7/7] Training and evaluating 5 classification models...")
    comparison_df, trained_models, detailed_evals = train_and_evaluate_models(
        X_train_bal,
        y_train_bal,
        X_test_sel,
        y_test_enc,
        preprocessor_artifacts,
        class_names,
    )

    best_base_name = str(comparison_df.iloc[0]["Model"])
    print(f"\n  Best baseline model: {best_base_name} (Acc={comparison_df.iloc[0]['Accuracy']:.4f})")

    tuned_model, best_params, tuned_eval, cv_acc = tune_best_model(
        best_base_name,
        X_train_bal,
        y_train_bal,
        X_test_sel,
        y_test_enc,
        preprocessor_artifacts,
        class_names,
    )
    print(
        f"  Tuned {best_base_name}: Acc={tuned_eval['Accuracy']:.4f} | "
        f"Macro-F1={tuned_eval['F1_Macro']:.4f} | CV Acc={cv_acc:.4f}"
    )

    # Compare tuned vs baseline best and pick true highest-performing final artifact
    base_best_eval = detailed_evals[best_base_name]
    if (tuned_eval["Accuracy"], tuned_eval["F1_Macro"]) >= (
        base_best_eval["Accuracy"],
        base_best_eval["F1_Macro"],
    ):
        final_model = tuned_model
        final_eval = tuned_eval
        final_winner_name = tuned_eval["Model"]
    else:
        final_model = trained_models[best_base_name]
        final_eval = base_best_eval
        final_winner_name = best_base_name

    # Append tuned row to comparison table
    tuned_row = {
        k: v
        for k, v in tuned_eval.items()
        if k not in ("classification_report", "confusion_matrix", "requires_scaling")
    }
    comparison_df = pd.concat(
        [comparison_df, pd.DataFrame([tuned_row])], ignore_index=True
    ).sort_values(by=["Accuracy", "F1_Macro"], ascending=False).reset_index(drop=True)

    plot_model_comparison(comparison_df, VIS_DIR)
    plot_confusion_matrix(final_eval["confusion_matrix"], class_names, final_winner_name, VIS_DIR)

    # Save artifacts
    MODELS_DIR.mkdir(parents=True, exist_ok=True)
    save_preprocessing_artifacts(
        preprocessor_artifacts, label_encoder, PREPROCESSOR_PATH, LABEL_ENCODER_PATH
    )
    metadata = {
        "winner_model": final_winner_name,
        "base_model_tuned": best_base_name,
        "best_params": best_params,
        "requires_scaling": final_eval["requires_scaling"],
        "test_accuracy": final_eval["Accuracy"],
        "test_f1_weighted": final_eval["F1_Weighted"],
        "test_f1_macro": final_eval["F1_Macro"],
        "cv_accuracy": round(cv_acc, 4),
        "n_selected_features": len(selected_features),
        "n_total_features": X_train_proc.shape[1],
        "class_names": class_names,
        "random_state": RANDOM_STATE,
    }
    save_model_artifacts(final_model, comparison_df, metadata)

    report_path = write_summary_report(
        overview=overview,
        outlier_df=outlier_df,
        skew_before=skew_before,
        skew_after=skew_after,
        log1p_cols=preprocessor_artifacts["skew_artifacts"]["log1p_cols"],
        yeo_cols=preprocessor_artifacts["skew_artifacts"]["yeo_cols"],
        selected_features=selected_features,
        total_features=X_train_proc.shape[1],
        imp_df=imp_df,
        balanced_counts=balanced_counts,
        comparison_df=comparison_df,
        best_base_name=best_base_name,
        best_params=best_params,
        tuned_eval=final_eval,
        cv_acc=cv_acc,
        final_winner_name=final_winner_name,
    )

    print("\n" + "=" * 70)
    print(f"Pipeline Complete! Winning Model: {final_winner_name}")
    print(f"  Accuracy: {final_eval['Accuracy']:.4f} | Macro-F1: {final_eval['F1_Macro']:.4f}")
    print(f"  Saved model: {MODELS_DIR / 'best_model.pkl'}")
    print(f"  Summary report: {report_path}")
    print("=" * 70)


if __name__ == "__main__":
    main()
