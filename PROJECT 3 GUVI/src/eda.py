"""Exploratory Data Analysis (EDA) and visualization generation for EcoType."""

from __future__ import annotations

from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import seaborn as sns

from src.config import RAW_NUMERIC_COLS, TARGET_COL, VIS_DIR, WILDERNESS_AREA_MAP

sns.set_theme(style="whitegrid", palette="viridis")
plt.rcParams.update({"figure.dpi": 140, "savefig.bbox": "tight"})


def plot_class_distribution(
    df: pd.DataFrame,
    balanced_counts: dict[str, int] | None = None,
    output_dir: Path = VIS_DIR,
) -> Path:
    """Visualize class imbalance in the raw dataset (and balanced training set if provided)."""
    output_dir.mkdir(parents=True, exist_ok=True)
    counts = df[TARGET_COL].value_counts()

    ncols = 2 if balanced_counts else 1
    fig, axes = plt.subplots(1, ncols, figsize=(7 * ncols + 1, 5))
    if ncols == 1:
        axes = [axes]

    colors = sns.color_palette("viridis", len(counts))
    bars = axes[0].barh(counts.index[::-1], counts.values[::-1], color=colors[::-1])
    axes[0].set_title("Original Dataset Class Distribution (Imbalanced)", fontsize=13, fontweight="bold")
    axes[0].set_xlabel("Sample Count")
    total = counts.sum()
    for bar, val in zip(bars, counts.values[::-1]):
        axes[0].text(
            val + total * 0.01,
            bar.get_y() + bar.get_height() / 2,
            f"{val:,} ({100 * val / total:.2f}%)",
            va="center",
            fontsize=9,
        )
    axes[0].set_xlim(0, counts.max() * 1.28)

    if balanced_counts:
        b_series = pd.Series(balanced_counts).reindex(counts.index)
        bars2 = axes[1].barh(b_series.index[::-1], b_series.values[::-1], color=colors[::-1])
        axes[1].set_title("Balanced Training Set After Resampling", fontsize=13, fontweight="bold")
        axes[1].set_xlabel("Training Sample Count")
        for bar, val in zip(bars2, b_series.values[::-1]):
            axes[1].text(
                val + b_series.max() * 0.02,
                bar.get_y() + bar.get_height() / 2,
                f"{int(val):,}",
                va="center",
                fontsize=9,
            )
        axes[1].set_xlim(0, b_series.max() * 1.22)

    plt.tight_layout()
    out_path = output_dir / "01_class_distribution.png"
    fig.savefig(out_path)
    plt.close(fig)
    return out_path


def plot_numeric_distributions(df: pd.DataFrame, output_dir: Path = VIS_DIR) -> Path:
    """Plot histograms with KDE for all 10 raw numeric cartographic features."""
    output_dir.mkdir(parents=True, exist_ok=True)
    fig, axes = plt.subplots(2, 5, figsize=(20, 8))
    axes = axes.flatten()

    for idx, col in enumerate(RAW_NUMERIC_COLS):
        sns.histplot(df[col], bins=35, kde=True, ax=axes[idx], color="#2a9d8f", edgecolor="white")
        skew_val = df[col].skew()
        axes[idx].set_title(f"{col}\n(skew = {skew_val:.2f})", fontsize=10, fontweight="bold")
        axes[idx].set_xlabel("")
        axes[idx].set_ylabel("Count" if idx % 5 == 0 else "")

    fig.suptitle("Univariate Distributions of Numeric Cartographic Features", fontsize=14, fontweight="bold", y=1.02)
    plt.tight_layout()
    out_path = output_dir / "02_feature_distributions.png"
    fig.savefig(out_path)
    plt.close(fig)
    return out_path


def plot_skewness_comparison(
    skew_before: dict[str, float],
    skew_after: dict[str, float],
    output_dir: Path = VIS_DIR,
) -> Path:
    """Compare feature skewness before and after log1p / Yeo-Johnson transformations."""
    output_dir.mkdir(parents=True, exist_ok=True)
    cols = list(skew_before.keys())
    df_sk = pd.DataFrame(
        {
            "Feature": cols,
            "Before Transform": [skew_before[c] for c in cols],
            "After Transform": [skew_after[c] for c in cols],
        }
    )
    df_melt = df_sk.melt(id_vars="Feature", var_name="Stage", value_name="Skewness")

    fig, ax = plt.subplots(figsize=(12, 6))
    sns.barplot(data=df_melt, y="Feature", x="Skewness", hue="Stage", ax=ax, palette=["#e76f51", "#2a9d8f"])
    ax.axvline(0.75, color="gray", linestyle="--", linewidth=1, label="|skew| = 0.75 threshold")
    ax.axvline(-0.75, color="gray", linestyle="--", linewidth=1)
    ax.axvline(0, color="black", linewidth=0.8)
    ax.set_title("Feature Skewness Before vs. After Transformation", fontsize=13, fontweight="bold")
    ax.legend(loc="lower right")
    plt.tight_layout()
    out_path = output_dir / "03_skewness_comparison.png"
    fig.savefig(out_path)
    plt.close(fig)
    return out_path


def plot_boxplots_by_cover_type(df: pd.DataFrame, output_dir: Path = VIS_DIR) -> Path:
    """Plot bivariate boxplots of key terrain features across the 7 forest cover types."""
    output_dir.mkdir(parents=True, exist_ok=True)
    key_cols = [
        "Elevation",
        "Slope",
        "Horizontal_Distance_To_Hydrology",
        "Horizontal_Distance_To_Roadways",
        "Horizontal_Distance_To_Fire_Points",
        "Hillshade_Noon",
    ]
    order = df.groupby(TARGET_COL)["Elevation"].median().sort_values(ascending=False).index

    fig, axes = plt.subplots(2, 3, figsize=(19, 10))
    axes = axes.flatten()
    for idx, col in enumerate(key_cols):
        sns.boxplot(
            data=df,
            x=TARGET_COL,
            y=col,
            hue=TARGET_COL,
            order=order,
            hue_order=order,
            palette="viridis",
            legend=False,
            showfliers=False,
            ax=axes[idx],
        )
        axes[idx].set_title(f"{col} by Forest Cover Type", fontsize=11, fontweight="bold")
        axes[idx].set_xlabel("")
        axes[idx].tick_params(axis="x", rotation=30)

    fig.suptitle("Bivariate Relationships: Key Cartographic Features vs. Cover Type", fontsize=14, fontweight="bold", y=1.01)
    plt.tight_layout()
    out_path = output_dir / "04_boxplots_by_cover_type.png"
    fig.savefig(out_path)
    plt.close(fig)
    return out_path


def plot_correlation_heatmap(df_features: pd.DataFrame, cols: list[str], output_dir: Path = VIS_DIR) -> Path:
    """Plot lower-triangle Pearson correlation heatmap for numeric and engineered features."""
    output_dir.mkdir(parents=True, exist_ok=True)
    corr = df_features[cols].corr()
    mask = np.triu(np.ones_like(corr, dtype=bool))

    fig, ax = plt.subplots(figsize=(14, 11))
    sns.heatmap(
        corr,
        mask=mask,
        annot=True,
        fmt=".2f",
        cmap="RdBu_r",
        center=0,
        vmin=-1,
        vmax=1,
        annot_kws={"size": 7},
        linewidths=0.5,
        ax=ax,
    )
    ax.set_title("Correlation Heatmap (Numeric & Engineered Features)", fontsize=14, fontweight="bold")
    plt.tight_layout()
    out_path = output_dir / "05_correlation_heatmap.png"
    fig.savefig(out_path)
    plt.close(fig)
    return out_path


def plot_categorical_relationships(df: pd.DataFrame, output_dir: Path = VIS_DIR) -> Path:
    """Visualize Wilderness Area and top Soil Types against Forest Cover Type."""
    output_dir.mkdir(parents=True, exist_ok=True)
    fig, axes = plt.subplots(1, 2, figsize=(16, 6))

    # Wilderness area stacked bar (normalized proportions)
    ct_wild = pd.crosstab(df["Wilderness_Area"], df[TARGET_COL], normalize="index") * 100
    ct_wild.index = [WILDERNESS_AREA_MAP.get(i, str(i)).split(" - ")[1] for i in ct_wild.index]
    ct_wild.plot(kind="bar", stacked=True, colormap="viridis", ax=axes[0], edgecolor="white")
    axes[0].set_title("Cover Type Composition by Wilderness Area (%)", fontsize=12, fontweight="bold")
    axes[0].set_ylabel("Percentage (%)")
    axes[0].set_xlabel("")
    axes[0].tick_params(axis="x", rotation=20)
    axes[0].legend(title="Cover Type", bbox_to_anchor=(1.01, 1), loc="upper left", fontsize=8)

    # Top 12 Soil types by frequency vs Cover_Type
    top_soils = df["Soil_Type"].value_counts().head(12).index
    ct_soil = pd.crosstab(df[df["Soil_Type"].isin(top_soils)]["Soil_Type"], df[TARGET_COL])
    ct_soil = ct_soil.loc[top_soils]
    ct_soil.plot(kind="bar", stacked=True, colormap="viridis", ax=axes[1], edgecolor="white", legend=False)
    axes[1].set_title("Top 12 Most Frequent Soil Types vs. Cover Type", fontsize=12, fontweight="bold")
    axes[1].set_ylabel("Sample Count")
    axes[1].set_xlabel("Soil Type ID")
    axes[1].tick_params(axis="x", rotation=0)

    plt.tight_layout()
    out_path = output_dir / "06_categorical_relationships.png"
    fig.savefig(out_path)
    plt.close(fig)
    return out_path
