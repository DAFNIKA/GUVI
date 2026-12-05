"""Reusable inference pipeline loading saved model, encoders, and preprocessor artifacts."""

from __future__ import annotations

import json
from typing import Any

import joblib
import numpy as np
import pandas as pd

from src.config import (
    BEST_MODEL_PATH,
    LABEL_ENCODER_PATH,
    MODEL_METADATA_PATH,
    PREPROCESSOR_PATH,
    RAW_FEATURE_COLS,
)
from src.data_preprocessing import transform_with_preprocessor


def load_inference_artifacts() -> dict[str, Any]:
    """Load saved model, label encoder, preprocessor artifacts, and metadata from disk."""
    model = joblib.load(BEST_MODEL_PATH)
    label_encoder = joblib.load(LABEL_ENCODER_PATH)
    preprocessor = joblib.load(PREPROCESSOR_PATH)
    metadata: dict[str, Any] = {}
    if MODEL_METADATA_PATH.exists():
        metadata = json.loads(MODEL_METADATA_PATH.read_text(encoding="utf-8"))
    return {
        "model": model,
        "label_encoder": label_encoder,
        "preprocessor": preprocessor,
        "metadata": metadata,
    }


def predict_cover_type(
    user_input: dict[str, Any] | pd.DataFrame,
    artifacts: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Predict forest cover type and class probabilities from raw input features."""
    if artifacts is None:
        artifacts = load_inference_artifacts()

    if isinstance(user_input, dict):
        input_df = pd.DataFrame([user_input], columns=RAW_FEATURE_COLS)
    else:
        input_df = user_input[RAW_FEATURE_COLS].copy()

    preprocessor = artifacts["preprocessor"]
    label_encoder = artifacts["label_encoder"]
    model = artifacts["model"]
    metadata = artifacts.get("metadata", {})

    X_transformed = transform_with_preprocessor(
        input_df, preprocessor, use_selected_features=True
    )

    # Apply scaler if the winning model expects scaled continuous features
    if metadata.get("requires_scaling", False):
        scaler = preprocessor["scaler"]
        all_cont = preprocessor["continuous_cols"]
        # Reconstruct full continuous array for scaler if needed, or use feature-matched scaling
        X_full = transform_with_preprocessor(
            input_df, preprocessor, use_selected_features=False
        )
        X_full[all_cont] = scaler.transform(X_full[all_cont])
        X_transformed = X_full[preprocessor["selected_features"]]

    pred_encoded = model.predict(X_transformed)
    # Inverse transform numeric class ID back to human-readable Cover_Type label
    pred_labels = label_encoder.inverse_transform(pred_encoded)

    if hasattr(model, "predict_proba"):
        probs = model.predict_proba(X_transformed)[0]
        class_names = label_encoder.inverse_transform(np.arange(len(probs)))
        prob_dict = {
            str(name): float(prob)
            for name, prob in sorted(
                zip(class_names, probs), key=lambda item: item[1], reverse=True
            )
        }
    else:
        prob_dict = {str(pred_labels[0]): 1.0}

    return {
        "predicted_label": str(pred_labels[0]),
        "predicted_encoded": int(pred_encoded[0]),
        "probabilities": prob_dict,
        "transformed_features": X_transformed,
    }
