"""Feature selection, class imbalance handling, multi-model training, tuning, and evaluation."""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

import joblib
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import seaborn as sns
from imblearn.over_sampling import RandomOverSampler
from sklearn.ensemble import RandomForestClassifier
from sklearn.feature_selection import VarianceThreshold
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    accuracy_score,
    classification_report,
    confusion_matrix,
    f1_score,
    precision_score,
    recall_score,
)
from sklearn.model_selection import RandomizedSearchCV, StratifiedKFold, cross_val_score
from sklearn.neighbors import KNeighborsClassifier
from sklearn.tree import DecisionTreeClassifier
from xgboost import XGBClassifier

from src.config import (
    BEST_MODEL_PATH,
    MODEL_COMPARISON_CSV,
    MODEL_METADATA_PATH,
    RANDOM_STATE,
    REPORTS_DIR,
    VIS_DIR,
)

sns.set_theme(style="whitegrid")
plt.rcParams.update({"figure.dpi": 140, "savefig.bbox": "tight"})


def perform_feature_selection(
    X_train: pd.DataFrame,
    y_train: np.ndarray,
    importance_threshold: float = 0.0005,
    output_dir: Path = VIS_DIR,
) -> tuple[list[str], pd.DataFrame]:
    """Remove near-zero-variance and low-importance features using baseline Random Forest."""
    # Step 1: Variance check (remove constant or near-constant binary soil indicators)
    vt = VarianceThreshold(threshold=1e-4)
    vt.fit(X_train)
    vt_keep = X_train.columns[vt.get_support()].tolist()
    X_vt = X_train[vt_keep]

    # Step 2: Baseline Random Forest feature importance
    baseline_rf = RandomForestClassifier(
        n_estimators=100,
        max_depth=25,
        random_state=RANDOM_STATE,
        n_jobs=-1,
    )
    baseline_rf.fit(X_vt, y_train)

    imp_df = (
        pd.DataFrame(
            {"Feature": X_vt.columns, "Importance": baseline_rf.feature_importances_}
        )
        .sort_values("Importance", ascending=False)
        .reset_index(drop=True)
    )

    selected_features = imp_df.loc[
        imp_df["Importance"] >= importance_threshold, "Feature"
    ].tolist()

    # Safety guard: always keep at least top 15 features
    if len(selected_features) < 15:
        selected_features = imp_df.head(15)["Feature"].tolist()

    # Plot top 25 features
    output_dir.mkdir(parents=True, exist_ok=True)
    top_imp = imp_df.head(25)
    colors = [
        "#2a9d8f" if f in selected_features else "#adb5bd"
        for f in top_imp["Feature"]
    ]
    fig, ax = plt.subplots(figsize=(11, 8))
    ax.barh(top_imp["Feature"][::-1], top_imp["Importance"][::-1], color=colors[::-1])
    ax.axvline(
        importance_threshold,
        color="#e76f51",
        linestyle="--",
        linewidth=1.5,
        label=f"Selection Threshold ({importance_threshold:.4f})",
    )
    ax.set_title(
        f"Top 25 Random Forest Feature Importances ({len(selected_features)}/{X_train.shape[1]} Selected)",
        fontsize=13,
        fontweight="bold",
    )
    ax.set_xlabel("Gini Importance")
    ax.legend(loc="lower right")
    plt.tight_layout()
    fig.savefig(output_dir / "07_feature_importance.png")
    plt.close(fig)

    return selected_features, imp_df


def apply_resampling(
    X_train: pd.DataFrame, y_train: np.ndarray
) -> tuple[pd.DataFrame, np.ndarray]:
    """Balance multi-class training distribution using RandomOverSampler."""
    ros = RandomOverSampler(random_state=RANDOM_STATE)
    X_res, y_res = ros.fit_resample(X_train, y_train)
    return pd.DataFrame(X_res, columns=X_train.columns), np.asarray(y_res)


def _scale_dataframes(
    X_train: pd.DataFrame,
    X_test: pd.DataFrame,
    preprocessor_artifacts: dict[str, Any],
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Apply pre-fitted StandardScaler to continuous columns present in selected features."""
    scaler = preprocessor_artifacts["scaler"]
    all_cont = preprocessor_artifacts["continuous_cols"]
    selected = list(X_train.columns)

    # Fit/transform continuous columns matching the fitted scaler column order
    cont_indices = [i for i, c in enumerate(all_cont) if c in selected]
    means = scaler.mean_[cont_indices]
    scales = scaler.scale_[cont_indices]
    selected_cont = [all_cont[i] for i in cont_indices]

    X_tr_scaled = X_train.copy()
    X_te_scaled = X_test.copy()
    X_tr_scaled[selected_cont] = (X_tr_scaled[selected_cont] - means) / scales
    X_te_scaled[selected_cont] = (X_te_scaled[selected_cont] - means) / scales
    return X_tr_scaled, X_te_scaled


def _evaluate_predictions(
    name: str,
    y_true: np.ndarray,
    y_pred: np.ndarray,
    train_time_s: float,
    class_names: list[str],
    requires_scaling: bool,
) -> dict[str, Any]:
    """Compute standardized multi-class evaluation metrics and reports."""
    acc = accuracy_score(y_true, y_pred)
    prec_w = precision_score(y_true, y_pred, average="weighted", zero_division=0)
    rec_w = recall_score(y_true, y_pred, average="weighted", zero_division=0)
    f1_w = f1_score(y_true, y_pred, average="weighted", zero_division=0)
    f1_macro = f1_score(y_true, y_pred, average="macro", zero_division=0)
    report = classification_report(
        y_true, y_pred, target_names=class_names, digits=4, zero_division=0
    )
    cm = confusion_matrix(y_true, y_pred)

    return {
        "Model": name,
        "Accuracy": round(float(acc), 4),
        "Precision_Weighted": round(float(prec_w), 4),
        "Recall_Weighted": round(float(rec_w), 4),
        "F1_Weighted": round(float(f1_w), 4),
        "F1_Macro": round(float(f1_macro), 4),
        "Train_Time_Sec": round(float(train_time_s), 2),
        "requires_scaling": requires_scaling,
        "classification_report": report,
        "confusion_matrix": cm,
    }


def train_and_evaluate_models(
    X_train_bal: pd.DataFrame,
    y_train_bal: np.ndarray,
    X_test: pd.DataFrame,
    y_test: np.ndarray,
    preprocessor_artifacts: dict[str, Any],
    class_names: list[str],
) -> tuple[pd.DataFrame, dict[str, Any], dict[str, Any]]:
    """Train 5 classification models, evaluate on hold-out test set, and return results."""
    X_train_scaled, X_test_scaled = _scale_dataframes(
        X_train_bal, X_test, preprocessor_artifacts
    )

    model_specs = [
        (
            "Random Forest",
            RandomForestClassifier(
                n_estimators=120,
                random_state=RANDOM_STATE,
                n_jobs=-1,
            ),
            False,
        ),
        (
            "XGBoost",
            XGBClassifier(
                n_estimators=220,
                max_depth=8,
                learning_rate=0.12,
                tree_method="hist",
                eval_metric="mlogloss",
                random_state=RANDOM_STATE,
                n_jobs=-1,
            ),
            False,
        ),
        (
            "Decision Tree",
            DecisionTreeClassifier(random_state=RANDOM_STATE),
            False,
        ),
        (
            "K-Nearest Neighbors (KNN)",
            KNeighborsClassifier(n_neighbors=5, weights="distance", n_jobs=-1),
            True,
        ),
        (
            "Logistic Regression",
            LogisticRegression(max_iter=400, random_state=RANDOM_STATE),
            True,
        ),
    ]

    results: list[dict[str, Any]] = []
    trained_models: dict[str, Any] = {}
    detailed_evals: dict[str, Any] = {}

    for name, estimator, needs_scaling in model_specs:
        X_tr = X_train_scaled if needs_scaling else X_train_bal
        X_te = X_test_scaled if needs_scaling else X_test

        t0 = time.perf_counter()
        estimator.fit(X_tr, y_train_bal)
        elapsed = time.perf_counter() - t0
        y_pred = estimator.predict(X_te)

        eval_info = _evaluate_predictions(
            name, y_test, y_pred, elapsed, class_names, needs_scaling
        )
        results.append(
            {
                k: v
                for k, v in eval_info.items()
                if k not in ("classification_report", "confusion_matrix", "requires_scaling")
            }
        )
        trained_models[name] = estimator
        detailed_evals[name] = eval_info
        print(
            f"  [Model] {name:<26} | Acc: {eval_info['Accuracy']:.4f} | "
            f"Macro-F1: {eval_info['F1_Macro']:.4f} | Time: {elapsed:.2f}s",
            flush=True,
        )

    comparison_df = (
        pd.DataFrame(results)
        .sort_values(by=["Accuracy", "F1_Macro"], ascending=False)
        .reset_index(drop=True)
    )
    return comparison_df, trained_models, detailed_evals


def tune_best_model(
    best_model_name: str,
    X_train_bal: pd.DataFrame,
    y_train_bal: np.ndarray,
    X_test: pd.DataFrame,
    y_test: np.ndarray,
    preprocessor_artifacts: dict[str, Any],
    class_names: list[str],
) -> tuple[Any, dict[str, Any], dict[str, Any], float]:
    """Tune hyperparameters of the best-performing model using RandomizedSearchCV."""
    needs_scaling = best_model_name in ("Logistic Regression", "K-Nearest Neighbors (KNN)")
    if needs_scaling:
        X_tr_full, X_te_full = _scale_dataframes(
            X_train_bal, X_test, preprocessor_artifacts
        )
    else:
        X_tr_full, X_te_full = X_train_bal, X_test

    # Use a stratified balanced subset (up to 105k rows) for fast 3-fold RandomizedSearchCV,
    # then refit the winning configuration on 100% of the balanced training set.
    rng = np.random.default_rng(RANDOM_STATE)
    sample_indices = []
    per_class_cap = 15000
    for cls in np.unique(y_train_bal):
        cls_idx = np.where(y_train_bal == cls)[0]
        if len(cls_idx) > per_class_cap:
            cls_idx = rng.choice(cls_idx, size=per_class_cap, replace=False)
        sample_indices.append(cls_idx)
    tune_idx = np.concatenate(sample_indices)
    rng.shuffle(tune_idx)

    X_tune = X_tr_full.iloc[tune_idx]
    y_tune = y_train_bal[tune_idx]

    if best_model_name == "Random Forest":
        base_est = RandomForestClassifier(random_state=RANDOM_STATE, n_jobs=-1)
        param_dist = {
            "n_estimators": [150, 220, 300],
            "max_depth": [None, 30, 40],
            "min_samples_split": [2, 4],
            "min_samples_leaf": [1, 2],
            "max_features": ["sqrt", 0.4, 0.6],
        }
    elif best_model_name == "XGBoost":
        base_est = XGBClassifier(
            tree_method="hist",
            eval_metric="mlogloss",
            random_state=RANDOM_STATE,
            n_jobs=-1,
        )
        param_dist = {
            "n_estimators": [250, 350, 450],
            "max_depth": [8, 10, 12],
            "learning_rate": [0.08, 0.12, 0.18],
            "subsample": [0.8, 0.9, 1.0],
            "colsample_bytree": [0.7, 0.85, 1.0],
        }
    else:
        base_est = DecisionTreeClassifier(random_state=RANDOM_STATE)
        param_dist = {
            "max_depth": [None, 20, 30, 40],
            "min_samples_split": [2, 5, 10],
            "min_samples_leaf": [1, 2, 4],
            "criterion": ["gini", "entropy"],
        }

    cv = StratifiedKFold(n_splits=3, shuffle=True, random_state=RANDOM_STATE)
    search = RandomizedSearchCV(
        estimator=base_est,
        param_distributions=param_dist,
        n_iter=8,
        scoring="f1_macro",
        cv=cv,
        random_state=RANDOM_STATE,
        n_jobs=1,  # Inner estimator already uses n_jobs=-1
        verbose=1,
    )

    print(f"  [Tuning] Running RandomizedSearchCV for {best_model_name} on {len(X_tune):,} balanced samples...", flush=True)
    search.fit(X_tune, y_tune)
    best_params = search.best_params_
    cv_best_score = float(search.best_score_)
    print(f"  [Tuning] Best CV Macro-F1: {cv_best_score:.4f} | Params: {best_params}", flush=True)

    # Refit best params on full balanced training set
    t0 = time.perf_counter()
    tuned_estimator = base_est.set_params(**best_params)
    tuned_estimator.fit(X_tr_full, y_train_bal)
    refit_time = time.perf_counter() - t0

    y_pred_tuned = tuned_estimator.predict(X_te_full)
    tuned_eval = _evaluate_predictions(
        f"{best_model_name} (Tuned)",
        y_test,
        y_pred_tuned,
        refit_time,
        class_names,
        needs_scaling,
    )

    # 3-fold CV validation score on the tuning fold for reproducibility verification
    cv_scores = cross_val_score(
        base_est.set_params(**best_params),
        X_tune,
        y_tune,
        cv=cv,
        scoring="accuracy",
        n_jobs=1,
    )
    cv_acc_mean = float(np.mean(cv_scores))

    return tuned_estimator, best_params, tuned_eval, cv_acc_mean


def plot_model_comparison(comparison_df: pd.DataFrame, output_dir: Path = VIS_DIR) -> Path:
    """Create grouped bar chart comparing Accuracy, Weighted F1, and Macro F1 across models."""
    output_dir.mkdir(parents=True, exist_ok=True)
    melted = comparison_df.melt(
        id_vars="Model",
        value_vars=["Accuracy", "F1_Weighted", "F1_Macro"],
        var_name="Metric",
        value_name="Score",
    )
    fig, ax = plt.subplots(figsize=(13, 6))
    sns.barplot(
        data=melted,
        x="Model",
        y="Score",
        hue="Metric",
        palette=["#264653", "#2a9d8f", "#e9c46a"],
        ax=ax,
    )
    for container in ax.containers:
        ax.bar_label(container, fmt="%.3f", fontsize=8, padding=2)
    ax.set_ylim(0, 1.08)
    ax.set_title("Classification Model Performance Comparison (Hold-out Test Set)", fontsize=13, fontweight="bold")
    ax.set_xlabel("")
    ax.tick_params(axis="x", rotation=15)
    ax.legend(loc="lower right")
    plt.tight_layout()
    out_path = output_dir / "08_model_comparison.png"
    fig.savefig(out_path)
    plt.close(fig)
    return out_path


def plot_confusion_matrix(
    cm: np.ndarray,
    class_names: list[str],
    model_name: str,
    output_dir: Path = VIS_DIR,
) -> Path:
    """Plot row-normalized and raw count confusion matrix heatmap for the best model."""
    output_dir.mkdir(parents=True, exist_ok=True)
    cm_norm = cm.astype(float) / cm.sum(axis=1, keepdims=True)
    annot = np.empty_like(cm, dtype=object)
    for i in range(cm.shape[0]):
        for j in range(cm.shape[1]):
            annot[i, j] = f"{cm_norm[i, j]*100:.1f}%\n({cm[i, j]:,})"

    fig, ax = plt.subplots(figsize=(11, 8.5))
    sns.heatmap(
        cm_norm,
        annot=annot,
        fmt="",
        cmap="YlGnBu",
        xticklabels=class_names,
        yticklabels=class_names,
        cbar_kws={"label": "Recall Proportion"},
        ax=ax,
    )
    ax.set_title(f"Confusion Matrix — {model_name}", fontsize=13, fontweight="bold")
    ax.set_xlabel("Predicted Cover Type", fontsize=11)
    ax.set_ylabel("Actual Cover Type", fontsize=11)
    plt.xticks(rotation=25, ha="right")
    plt.yticks(rotation=0)
    plt.tight_layout()
    out_path = output_dir / "09_best_model_confusion_matrix.png"
    fig.savefig(out_path)
    plt.close(fig)
    return out_path


def save_model_artifacts(
    best_model: Any,
    comparison_df: pd.DataFrame,
    metadata: dict[str, Any],
) -> None:
    """Persist trained best model, comparison CSV, and JSON metadata."""
    BEST_MODEL_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)

    joblib.dump(best_model, BEST_MODEL_PATH, compress=3)
    comparison_df.to_csv(MODEL_COMPARISON_CSV, index=False)
    MODEL_METADATA_PATH.write_text(json.dumps(metadata, indent=2), encoding="utf-8")
