"""Automated verification tests for EcoType preprocessing, encoding, saved artifacts, and inference."""

from __future__ import annotations

import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import numpy as np
import pandas as pd

from src.config import (
    BEST_MODEL_PATH,
    DATA_PATH,
    LABEL_ENCODER_PATH,
    MODEL_COMPARISON_CSV,
    PREPROCESSOR_PATH,
    RAW_FEATURE_COLS,
)
from src.data_preprocessing import load_dataset, transform_with_preprocessor
from src.inference import load_inference_artifacts, predict_cover_type


def test_dataset_schema():
    df = load_dataset(DATA_PATH)
    assert df.shape == (145890, 13)
    assert df["Cover_Type"].nunique() == 7


def test_saved_artifacts_exist():
    assert BEST_MODEL_PATH.exists()
    assert LABEL_ENCODER_PATH.exists()
    assert PREPROCESSOR_PATH.exists()
    assert MODEL_COMPARISON_CSV.exists()


def test_inference_and_inverse_transform():
    artifacts = load_inference_artifacts()
    sample = {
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
    }
    res = predict_cover_type(sample, artifacts)
    valid_classes = set(artifacts["label_encoder"].classes_)
    assert res["predicted_label"] in valid_classes
    assert abs(sum(res["probabilities"].values()) - 1.0) < 1e-4


def test_preprocessing_deterministic_single_vs_batch():
    artifacts = load_inference_artifacts()
    df = load_dataset(DATA_PATH).head(5)[RAW_FEATURE_COLS]
    batch_proc = transform_with_preprocessor(df, artifacts["preprocessor"], use_selected_features=True)
    single_proc = transform_with_preprocessor(df.iloc[[0]], artifacts["preprocessor"], use_selected_features=True)
    assert list(batch_proc.columns) == list(single_proc.columns)
    assert np.allclose(batch_proc.iloc[0].values, single_proc.iloc[0].values, atol=1e-5)
