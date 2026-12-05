"""Data loading, cleaning, outlier treatment, skewness correction, feature engineering, and encoding."""

from __future__ import annotations

from typing import Any

import joblib
import numpy as np
import pandas as pd
from sklearn.preprocessing import LabelEncoder, OneHotEncoder, PowerTransformer, StandardScaler

from src.config import (
    CATEGORICAL_COLS,
    DATA_PATH,
    RAW_FEATURE_COLS,
    RAW_NUMERIC_COLS,
    TARGET_COL,
)


def load_dataset(path=DATA_PATH) -> pd.DataFrame:
    """Load the Forest Cover Type dataset from CSV."""
    df = pd.read_csv(path)
    expected = set(RAW_FEATURE_COLS + [TARGET_COL])
    missing = expected - set(df.columns)
    if missing:
        raise ValueError(f"Dataset missing expected columns: {sorted(missing)}")
    return df


def get_data_overview(df: pd.DataFrame) -> dict[str, Any]:
    """Compute summary statistics, missing counts, duplicates, and target counts."""
    return {
        "shape": df.shape,
        "columns": list(df.columns),
        "dtypes": df.dtypes.astype(str).to_dict(),
        "missing_values": df.isnull().sum().to_dict(),
        "total_missing": int(df.isnull().sum().sum()),
        "duplicate_rows": int(df.duplicated().sum()),
        "target_counts": df[TARGET_COL].value_counts().to_dict(),
        "describe": df.describe().T,
    }


def fit_imputer_stats(df: pd.DataFrame) -> dict[str, Any]:
    """Fit median/mode imputation statistics on training data."""
    num_medians = {
        col: float(df[col].median()) for col in RAW_NUMERIC_COLS if col in df.columns
    }
    cat_modes = {
        col: int(df[col].mode().iloc[0]) for col in CATEGORICAL_COLS if col in df.columns
    }
    return {"num_medians": num_medians, "cat_modes": cat_modes}


def apply_imputation(df: pd.DataFrame, imputer_stats: dict[str, Any]) -> pd.DataFrame:
    """Apply pre-computed median/mode imputation without mutating input DataFrame."""
    out = df.copy()
    for col, med in imputer_stats["num_medians"].items():
        if col in out.columns:
            out[col] = pd.to_numeric(out[col], errors="coerce").fillna(med)
    for col, mode_val in imputer_stats["cat_modes"].items():
        if col in out.columns:
            out[col] = pd.to_numeric(out[col], errors="coerce").fillna(mode_val).astype(int)
    return out


def engineer_features(df: pd.DataFrame) -> pd.DataFrame:
    """Create domain-specific cartographic, hydrological, solar, and cyclical features."""
    out = df.copy()

    # Euclidean distance to nearest surface water & actual water elevation
    out["Euclidean_Distance_To_Hydrology"] = np.sqrt(
        out["Horizontal_Distance_To_Hydrology"] ** 2
        + out["Vertical_Distance_To_Hydrology"] ** 2
    )
    out["Hydrology_Elevation_Diff"] = (
        out["Elevation"] - out["Vertical_Distance_To_Hydrology"]
    )

    # Solar illumination aggregates and diurnal variation
    out["Mean_Hillshade"] = (
        out["Hillshade_9am"] + out["Hillshade_Noon"] + out["Hillshade_3pm"]
    ) / 3.0
    out["Hillshade_9am_3pm_Diff"] = out["Hillshade_9am"] - out["Hillshade_3pm"]
    out["Hillshade_Noon_9am_Diff"] = out["Hillshade_Noon"] - out["Hillshade_9am"]

    # Proximity relationships (roadways vs wildfire ignition & hydrology)
    out["Road_Fire_Diff"] = (
        out["Horizontal_Distance_To_Roadways"]
        - out["Horizontal_Distance_To_Fire_Points"]
    )
    out["Road_Fire_Mean"] = (
        out["Horizontal_Distance_To_Roadways"]
        + out["Horizontal_Distance_To_Fire_Points"]
    ) / 2.0
    out["Hydro_Road_Ratio"] = out["Horizontal_Distance_To_Hydrology"] / (
        out["Horizontal_Distance_To_Roadways"] + 1.0
    )

    # Cyclical encoding for circular Aspect (0-360 degrees)
    aspect_rad = np.deg2rad(out["Aspect"])
    out["Aspect_Sin"] = np.sin(aspect_rad)
    out["Aspect_Cos"] = np.cos(aspect_rad)

    return out


def summarize_outliers_iqr_zscore(df: pd.DataFrame, cols: list[str]) -> pd.DataFrame:
    """Compute IQR (1.5x) and Z-score (|z| > 3) outlier counts for reporting."""
    rows = []
    for col in cols:
        series = df[col].astype(float)
        q1, q3 = series.quantile(0.25), series.quantile(0.75)
        iqr = q3 - q1
        lower_iqr, upper_iqr = q1 - 1.5 * iqr, q3 + 1.5 * iqr
        iqr_outliers = int(((series < lower_iqr) | (series > upper_iqr)).sum())

        std = series.std()
        if std > 0:
            z = (series - series.mean()) / std
            z_outliers = int((z.abs() > 3.0).sum())
        else:
            z_outliers = 0

        rows.append(
            {
                "Feature": col,
                "Q1": round(q1, 2),
                "Q3": round(q3, 2),
                "IQR": round(iqr, 2),
                "IQR_Outliers_1.5x": iqr_outliers,
                "IQR_Outliers_Pct": round(100.0 * iqr_outliers / len(df), 2),
                "ZScore_Outliers_3std": z_outliers,
                "ZScore_Outliers_Pct": round(100.0 * z_outliers / len(df), 2),
            }
        )
    return pd.DataFrame(rows)


def fit_outlier_bounds(
    df: pd.DataFrame, cols: list[str], iqr_factor: float = 3.0
) -> dict[str, tuple[float, float]]:
    """Compute winsorization bounds using Tukey fences (3.0 * IQR for extreme outliers)."""
    bounds: dict[str, tuple[float, float]] = {}
    for col in cols:
        q1 = float(df[col].quantile(0.25))
        q3 = float(df[col].quantile(0.75))
        iqr = q3 - q1
        if iqr > 0:
            bounds[col] = (q1 - iqr_factor * iqr, q3 + iqr_factor * iqr)
    return bounds


def apply_outlier_capping(
    df: pd.DataFrame, bounds: dict[str, tuple[float, float]]
) -> pd.DataFrame:
    """Clip continuous features to pre-fitted outlier bounds."""
    out = df.copy()
    for col, (low, high) in bounds.items():
        if col in out.columns:
            out[col] = out[col].clip(lower=low, upper=high)
    return out


def fit_skew_transformers(
    df: pd.DataFrame, numeric_cols: list[str], skew_threshold: float = 0.75
) -> dict[str, Any]:
    """Fit log1p (for non-negative right-skewed) and Yeo-Johnson (for signed/left-skewed) transforms."""
    skewness = df[numeric_cols].skew()
    log1p_cols: list[str] = []
    yeo_cols: list[str] = []

    for col in numeric_cols:
        sk = float(skewness[col])
        if abs(sk) > skew_threshold:
            if sk > 0 and float(df[col].min()) >= 0:
                log1p_cols.append(col)
            else:
                yeo_cols.append(col)

    power_transformer = None
    if yeo_cols:
        power_transformer = PowerTransformer(method="yeo-johnson", standardize=False)
        power_transformer.fit(df[yeo_cols])

    return {
        "log1p_cols": log1p_cols,
        "yeo_cols": yeo_cols,
        "power_transformer": power_transformer,
        "skew_before": skewness.to_dict(),
    }


def apply_skew_transforms(
    df: pd.DataFrame, skew_artifacts: dict[str, Any]
) -> pd.DataFrame:
    """Apply fitted log1p and Yeo-Johnson skewness transformations."""
    out = df.copy()
    for col in skew_artifacts["log1p_cols"]:
        if col in out.columns:
            # Guard against negatives in inference inputs before log1p
            out[col] = np.log1p(np.maximum(out[col].astype(float), 0.0))

    yeo_cols = skew_artifacts["yeo_cols"]
    pt = skew_artifacts["power_transformer"]
    if yeo_cols and pt is not None:
        out[yeo_cols] = pt.transform(out[yeo_cols])

    return out


def fit_full_preprocessor(
    X_train_raw: pd.DataFrame, y_train_raw: pd.Series
) -> tuple[pd.DataFrame, np.ndarray, dict[str, Any], LabelEncoder]:
    """Fit the complete preprocessing, feature engineering, and encoding pipeline on training data."""
    imputer_stats = fit_imputer_stats(X_train_raw)
    X_clean = apply_imputation(X_train_raw, imputer_stats)

    X_feat = engineer_features(X_clean)

    # Identify all continuous numeric columns (raw numeric + engineered) excluding categoricals
    continuous_cols = [c for c in X_feat.columns if c not in CATEGORICAL_COLS]

    # Outlier bounds (extreme 3.0 * IQR fence to remove severe anomalies while preserving terrain extremes)
    outlier_bounds = fit_outlier_bounds(X_feat, continuous_cols, iqr_factor=3.0)
    X_capped = apply_outlier_capping(X_feat, outlier_bounds)

    # Skewness transformations
    skew_artifacts = fit_skew_transformers(X_capped, continuous_cols, skew_threshold=0.75)
    X_skewed = apply_skew_transforms(X_capped, skew_artifacts)

    # Categorical One-Hot Encoding
    ohe = OneHotEncoder(handle_unknown="ignore", sparse_output=False, dtype=np.float32)
    cat_encoded = ohe.fit_transform(X_skewed[CATEGORICAL_COLS])
    cat_feature_names = list(ohe.get_feature_names_out(CATEGORICAL_COLS))

    X_num_part = X_skewed[continuous_cols].astype(np.float32).reset_index(drop=True)
    X_cat_part = pd.DataFrame(cat_encoded, columns=cat_feature_names)
    X_processed = pd.concat([X_num_part, X_cat_part], axis=1)

    # Fit StandardScaler (used by scale-sensitive models like Logistic Regression & KNN)
    scaler = StandardScaler()
    scaler.fit(X_processed[continuous_cols])

    # Target LabelEncoder
    label_encoder = LabelEncoder()
    y_encoded = label_encoder.fit_transform(y_train_raw)

    preprocessor_artifacts = {
        "imputer_stats": imputer_stats,
        "continuous_cols": continuous_cols,
        "outlier_bounds": outlier_bounds,
        "skew_artifacts": skew_artifacts,
        "ohe": ohe,
        "cat_feature_names": cat_feature_names,
        "all_feature_names": list(X_processed.columns),
        "selected_features": list(X_processed.columns),  # Updated after feature selection
        "scaler": scaler,
    }

    return X_processed, y_encoded, preprocessor_artifacts, label_encoder


def transform_with_preprocessor(
    X_raw: pd.DataFrame,
    preprocessor_artifacts: dict[str, Any],
    use_selected_features: bool = True,
) -> pd.DataFrame:
    """Transform validation/test or single-row inference data using fitted artifacts."""
    X_clean = apply_imputation(X_raw, preprocessor_artifacts["imputer_stats"])
    X_feat = engineer_features(X_clean)
    X_capped = apply_outlier_capping(X_feat, preprocessor_artifacts["outlier_bounds"])
    X_skewed = apply_skew_transforms(X_capped, preprocessor_artifacts["skew_artifacts"])

    continuous_cols = preprocessor_artifacts["continuous_cols"]
    ohe = preprocessor_artifacts["ohe"]
    cat_feature_names = preprocessor_artifacts["cat_feature_names"]

    cat_encoded = ohe.transform(X_skewed[CATEGORICAL_COLS])
    X_num_part = X_skewed[continuous_cols].astype(np.float32).reset_index(drop=True)
    X_cat_part = pd.DataFrame(cat_encoded, columns=cat_feature_names)
    X_processed = pd.concat([X_num_part, X_cat_part], axis=1)

    if use_selected_features and "selected_features" in preprocessor_artifacts:
        X_processed = X_processed[preprocessor_artifacts["selected_features"]]

    return X_processed


def save_preprocessing_artifacts(
    preprocessor_artifacts: dict[str, Any],
    label_encoder: LabelEncoder,
    preprocessor_path,
    label_encoder_path,
) -> None:
    """Persist fitted preprocessing pipeline and label encoder to disk."""
    joblib.dump(preprocessor_artifacts, preprocessor_path)
    joblib.dump(label_encoder, label_encoder_path)
