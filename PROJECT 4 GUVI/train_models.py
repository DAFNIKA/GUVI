"""
Diamond Dynamics: End-to-End Training Pipeline
Trains regression models (5 ML + PyTorch ANN) and K-Means clustering + PCA,
evaluates all models, and saves the best artifacts as .pkl files in models/.
"""

import os
import pickle
import numpy as np
import pandas as pd
import torch
import torch.nn as nn
from torch.utils.data import TensorDataset, DataLoader

from sklearn.model_selection import train_test_split
from sklearn.preprocessing import StandardScaler
from sklearn.metrics import (
    mean_absolute_error,
    mean_squared_error,
    r2_score,
    silhouette_score,
)
from sklearn.linear_model import LinearRegression
from sklearn.tree import DecisionTreeRegressor
from sklearn.ensemble import RandomForestRegressor
from sklearn.neighbors import KNeighborsRegressor
from sklearn.cluster import KMeans
from sklearn.decomposition import PCA
from xgboost import XGBRegressor

USD_TO_INR = 84.0

CUT_MAP = {"Fair": 0, "Good": 1, "Very Good": 2, "Premium": 3, "Ideal": 4}
COLOR_MAP = {"J": 0, "I": 1, "H": 2, "G": 3, "F": 4, "E": 5, "D": 6}
CLARITY_MAP = {
    "I1": 0,
    "SI2": 1,
    "SI1": 2,
    "VS2": 3,
    "VS1": 4,
    "VVS2": 5,
    "VVS1": 6,
    "IF": 7,
}
CARAT_CAT_MAP = {"Light": 0, "Medium": 1, "Heavy": 2}


class DiamondANN(nn.Module):
    """Multi-Layer Perceptron (ANN) in PyTorch for diamond price prediction."""

    def __init__(self, in_dim: int):
        super().__init__()
        self.net = nn.Sequential(
            nn.Linear(in_dim, 128),
            nn.BatchNorm1d(128),
            nn.ReLU(),
            nn.Dropout(0.1),
            nn.Linear(128, 64),
            nn.BatchNorm1d(64),
            nn.ReLU(),
            nn.Linear(64, 32),
            nn.ReLU(),
            nn.Linear(32, 1),
        )

    def forward(self, x: torch.Tensor) -> torch.Tensor:
        return self.net(x).squeeze(-1)


def get_carat_category(carat: float) -> str:
    if carat < 0.5:
        return "Light"
    if carat <= 1.5:
        return "Medium"
    return "Heavy"


def load_and_clean_data(csv_path: str = "data/diamonds.csv") -> pd.DataFrame:
    df = pd.read_csv(csv_path)
    df = df.drop_duplicates().reset_index(drop=True)

    # 1. Convert zeros and extreme physical measurement errors in x, y, z to NaN
    for col in ["x", "y", "z"]:
        df.loc[df[col] <= 0, col] = np.nan
    # Impossible physical dimensions (e.g., y=58.9, z=31.8) via Z-score > 4
    for col in ["x", "y", "z"]:
        z_scores = (df[col] - df[col].mean(skipna=True)) / df[col].std(skipna=True)
        df.loc[z_scores.abs() > 4.0, col] = np.nan

    # Impute missing x, y, z using carat-decile medians
    carat_bins = pd.qcut(df["carat"], q=10, duplicates="drop")
    for col in ["x", "y", "z"]:
        df[col] = df[col].fillna(df.groupby(carat_bins, observed=True)[col].transform("median"))
        df[col] = df[col].fillna(df[col].median())

    # 2. IQR capping on depth and table to treat extreme measurement outliers
    for col in ["depth", "table"]:
        q1, q3 = df[col].quantile(0.25), df[col].quantile(0.75)
        iqr = q3 - q1
        df[col] = df[col].clip(q1 - 1.5 * iqr, q3 + 1.5 * iqr)

    return df


def engineer_features(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df["price_inr"] = df["price"] * USD_TO_INR
    df["Volume"] = df["x"] * df["y"] * df["z"]
    df["Price_per_Carat"] = df["price_inr"] / df["carat"]
    df["Dimension_Ratio"] = (df["x"] + df["y"]) / (2.0 * df["z"])
    df["Carat_Category"] = df["carat"].apply(get_carat_category)

    # Skewness-reduced log1p transforms for skewed physical attributes
    for col in ["carat", "x", "y", "z", "Volume"]:
        df[f"{col}_log"] = np.log1p(df[col])

    # Ordinal encodings
    df["cut_enc"] = df["cut"].map(CUT_MAP)
    df["color_enc"] = df["color"].map(COLOR_MAP)
    df["clarity_enc"] = df["clarity"].map(CLARITY_MAP)
    df["Carat_Category_enc"] = df["Carat_Category"].map(CARAT_CAT_MAP)
    return df


def evaluate_predictions(y_true: np.ndarray, y_pred: np.ndarray) -> dict:
    mae = mean_absolute_error(y_true, y_pred)
    mse = mean_squared_error(y_true, y_pred)
    rmse = float(np.sqrt(mse))
    r2 = r2_score(y_true, y_pred)
    return {"MAE": float(mae), "MSE": float(mse), "RMSE": rmse, "R2": float(r2)}


def main():
    os.makedirs("models", exist_ok=True)
    df_clean = load_and_clean_data("data/diamonds.csv")
    df = engineer_features(df_clean)
    df.to_csv("data/diamonds_processed.csv", index=False)

    # Selected features (excluding price, price_inr, Price_per_Carat to prevent leakage)
    # Using log-transformed skewed features + raw geometric ratios + ordinal quality encodings
    reg_features = [
        "carat",
        "carat_log",
        "x_log",
        "y_log",
        "z_log",
        "Volume_log",
        "Dimension_Ratio",
        "depth",
        "table",
        "cut_enc",
        "color_enc",
        "clarity_enc",
        "Carat_Category_enc",
    ]

    X = df[reg_features]
    y = df["price_inr"].values
    y_log = np.log1p(y)

    X_train, X_test, y_train, y_test, y_train_log, y_test_log = train_test_split(
        X, y, y_log, test_size=0.2, random_state=42
    )

    scaler_reg = StandardScaler()
    X_train_sc = scaler_reg.fit_transform(X_train)
    X_test_sc = scaler_reg.transform(X_test)

    # Train 5 ML regression models
    ml_configs = {
        "Linear Regression": (LinearRegression(), True, True),
        "Decision Tree": (
            DecisionTreeRegressor(max_depth=14, min_samples_leaf=5, random_state=42),
            False,
            False,
        ),
        "Random Forest": (
            RandomForestRegressor(
                n_estimators=150, max_depth=18, min_samples_leaf=2, random_state=42, n_jobs=-1
            ),
            False,
            False,
        ),
        "XGBoost": (
            XGBRegressor(
                n_estimators=350,
                max_depth=7,
                learning_rate=0.06,
                subsample=0.85,
                colsample_bytree=0.85,
                random_state=42,
                n_jobs=-1,
            ),
            False,
            True,
        ),
        "KNN": (KNeighborsRegressor(n_neighbors=7, weights="distance", n_jobs=-1), True, False),
    }

    trained_models = {}
    eval_rows = []
    max_y_log = float(y_train_log.max() * 1.15)

    for name, (model, uses_scaler, uses_log_target) in ml_configs.items():
        Xtr = X_train_sc if uses_scaler else X_train
        Xte = X_test_sc if uses_scaler else X_test
        target = y_train_log if uses_log_target else y_train
        model.fit(Xtr, target)
        preds = model.predict(Xte)
        if uses_log_target:
            preds = np.expm1(np.clip(preds, 0.0, max_y_log))
        metrics = evaluate_predictions(y_test, preds)
        eval_rows.append({"Model": name, **metrics})
        trained_models[name] = {
            "model": model,
            "uses_scaler": uses_scaler,
            "uses_log_target": uses_log_target,
        }
        print(
            f"{name:20s} | MAE: {metrics['MAE']:>10,.2f} | RMSE: {metrics['RMSE']:>10,.2f} | R2: {metrics['R2']:.5f}"
        )

    # Train PyTorch ANN on scaled log1p target (prevents exponential blowup)
    torch.manual_seed(42)
    y_scaler = StandardScaler()
    y_train_log_sc = y_scaler.fit_transform(y_train_log.reshape(-1, 1)).ravel()

    ann = DiamondANN(X_train_sc.shape[1])
    optimizer = torch.optim.Adam(ann.parameters(), lr=2e-3, weight_decay=1e-5)
    scheduler = torch.optim.lr_scheduler.ReduceLROnPlateau(optimizer, mode="min", factor=0.5, patience=3)
    loss_fn = nn.MSELoss()

    train_ds = TensorDataset(
        torch.tensor(X_train_sc, dtype=torch.float32),
        torch.tensor(y_train_log_sc, dtype=torch.float32),
    )
    train_dl = DataLoader(train_ds, batch_size=512, shuffle=True)

    for epoch in range(30):
        ann.train()
        epoch_loss = 0.0
        for bx, by in train_dl:
            optimizer.zero_grad()
            pred = ann(bx)
            loss = loss_fn(pred, by)
            loss.backward()
            optimizer.step()
            epoch_loss += loss.item() * len(bx)
        scheduler.step(epoch_loss / len(train_ds))

    ann.eval()
    with torch.no_grad():
        ann_pred_sc = ann(torch.tensor(X_test_sc, dtype=torch.float32)).numpy()
    ann_pred_log = y_scaler.inverse_transform(ann_pred_sc.reshape(-1, 1)).ravel()
    ann_pred = np.expm1(np.clip(ann_pred_log, 0.0, max_y_log))
    ann_metrics = evaluate_predictions(y_test, ann_pred)
    eval_rows.append({"Model": "PyTorch ANN", **ann_metrics})
    print(
        f"{'PyTorch ANN':20s} | MAE: {ann_metrics['MAE']:>10,.2f} | RMSE: {ann_metrics['RMSE']:>10,.2f} | R2: {ann_metrics['R2']:.5f}"
    )

    eval_df = pd.DataFrame(eval_rows).sort_values("R2", ascending=False).reset_index(drop=True)
    eval_df.to_csv("models/model_comparison.csv", index=False)

    # Save best sklearn/xgb model as .pkl (and also save PyTorch ANN weights separately)
    torch.save(
        {"state_dict": ann.state_dict(), "y_scaler": y_scaler, "in_dim": X_train_sc.shape[1]},
        "models/ann_model.pt",
    )

    best_sk_row = eval_df[eval_df["Model"] != "PyTorch ANN"].iloc[0]
    best_name = best_sk_row["Model"]
    best_info = trained_models[best_name]

    # If PyTorch ANN beat everything, we'd note it, otherwise best sklearn/xgb is pickled directly
    best_reg_bundle = {
        "model_name": best_name,
        "model": best_info["model"],
        "uses_scaler": best_info["uses_scaler"],
        "uses_log_target": best_info["uses_log_target"],
        "scaler": scaler_reg,
        "features": reg_features,
        "max_y_log": max_y_log,
        "usd_to_inr": USD_TO_INR,
        "cut_map": CUT_MAP,
        "color_map": COLOR_MAP,
        "clarity_map": CLARITY_MAP,
        "carat_cat_map": CARAT_CAT_MAP,
        "metrics": best_sk_row.to_dict(),
    }
    with open("models/best_regression_model.pkl", "wb") as f:
        pickle.dump(best_reg_bundle, f)
    print(f"\nSaved best regression model ({best_name}) -> models/best_regression_model.pkl")

    # ==========================================================
    # 2. Clustering (Market Segmentation) - Dropping price!
    # ==========================================================
    clust_features = [
        "carat",
        "x",
        "y",
        "z",
        "Volume",
        "Dimension_Ratio",
        "cut_enc",
        "color_enc",
        "clarity_enc",
    ]
    scaler_cl = StandardScaler()
    X_cl_sc = scaler_cl.fit_transform(df[clust_features])

    k_scores = []
    for k in range(2, 9):
        km_tmp = KMeans(n_clusters=k, random_state=42, n_init=10)
        lbl_tmp = km_tmp.fit_predict(X_cl_sc)
        sil_tmp = silhouette_score(X_cl_sc, lbl_tmp, sample_size=10000, random_state=42)
        k_scores.append({"k": k, "inertia": float(km_tmp.inertia_), "silhouette": float(sil_tmp)})
    k_scores_df = pd.DataFrame(k_scores)
    k_scores_df.to_csv("models/clustering_k_scores.csv", index=False)
    print("\nClustering k evaluation:")
    print(k_scores_df.to_string(index=False))

    # Select k=3 from Elbow Method inflection + 3-tier business segmentation
    optimal_k = 3
    kmeans = KMeans(n_clusters=optimal_k, random_state=42, n_init=20)
    df["cluster"] = kmeans.fit_predict(X_cl_sc)
    final_sil = silhouette_score(X_cl_sc, df["cluster"], sample_size=15000, random_state=42)

    # Analyze cluster stats & assign ordered descriptive names by mean carat/price
    profile = (
        df.groupby("cluster")
        .agg(
            count=("carat", "count"),
            avg_carat=("carat", "mean"),
            avg_price_inr=("price_inr", "mean"),
            avg_price_per_carat=("Price_per_Carat", "mean"),
            avg_cut=("cut_enc", "mean"),
            avg_color=("color_enc", "mean"),
            avg_clarity=("clarity_enc", "mean"),
            top_cut=("cut", lambda s: s.mode().iloc[0]),
            top_clarity=("clarity", lambda s: s.mode().iloc[0]),
        )
        .reset_index()
        .sort_values("avg_carat")
        .reset_index(drop=True)
    )

    if optimal_k == 3:
        names = [
            "Affordable Small Diamonds",
            "Mid-range Balanced Diamonds",
            "Premium Heavy Diamonds",
        ]
        descs = [
            "Small, budget-friendly stones with high cut/clarity grades ideal for everyday jewelry.",
            "Balanced in carat weight, proportions, and cost for versatile mid-tier purchases.",
            "Large, high-carat, high-value statement stones commanding premium market pricing.",
        ]
    else:
        names = [f"Market Segment {i+1}" for i in range(optimal_k)]
        descs = ["Distinct diamond market segment."] * optimal_k

    cluster_name_map = {}
    cluster_desc_map = {}
    for idx, row in profile.iterrows():
        cid = int(row["cluster"])
        cluster_name_map[cid] = names[idx]
        cluster_desc_map[cid] = descs[idx]

    profile["cluster_name"] = profile["cluster"].map(cluster_name_map)
    profile["description"] = profile["cluster"].map(cluster_desc_map)
    profile.to_csv("models/cluster_profiles.csv", index=False)
    print("\nCluster Profiles:")
    print(profile[["cluster", "cluster_name", "count", "avg_carat", "avg_price_inr", "top_cut"]].to_string(index=False))

    # Fit 2D and 3D PCA for visualization in notebook & Streamlit
    pca_2d = PCA(n_components=2, random_state=42)
    coords_2d = pca_2d.fit_transform(X_cl_sc)
    pca_3d = PCA(n_components=3, random_state=42)
    coords_3d = pca_3d.fit_transform(X_cl_sc)

    # Save a lightweight sample of clustered points for fast Streamlit PCA overlay
    sample_idx = np.random.RandomState(42).choice(len(df), size=min(2500, len(df)), replace=False)
    sample_df = pd.DataFrame({
        "pca1": coords_2d[sample_idx, 0],
        "pca2": coords_2d[sample_idx, 1],
        "pca3_1": coords_3d[sample_idx, 0],
        "pca3_2": coords_3d[sample_idx, 1],
        "pca3_3": coords_3d[sample_idx, 2],
        "cluster": df["cluster"].iloc[sample_idx].values,
        "cluster_name": df["cluster"].iloc[sample_idx].map(cluster_name_map).values,
        "carat": df["carat"].iloc[sample_idx].values,
        "price_inr": df["price_inr"].iloc[sample_idx].values,
        "cut": df["cut"].iloc[sample_idx].values,
    })

    clustering_bundle = {
        "model": kmeans,
        "scaler": scaler_cl,
        "features": clust_features,
        "optimal_k": optimal_k,
        "inertia": float(kmeans.inertia_),
        "silhouette": float(final_sil),
        "pca_2d": pca_2d,
        "pca_3d": pca_3d,
        "pca_2d_var_ratio": pca_2d.explained_variance_ratio_.tolist(),
        "pca_3d_var_ratio": pca_3d.explained_variance_ratio_.tolist(),
        "cluster_name_map": cluster_name_map,
        "cluster_desc_map": cluster_desc_map,
        "cluster_profiles": profile,
        "pca_sample": sample_df,
        "cut_map": CUT_MAP,
        "color_map": COLOR_MAP,
        "clarity_map": CLARITY_MAP,
    }
    with open("models/best_clustering_model.pkl", "wb") as f:
        pickle.dump(clustering_bundle, f)
    print(f"\nSaved clustering model (k={optimal_k}, silhouette={final_sil:.4f}) -> models/best_clustering_model.pkl")


if __name__ == "__main__":
    main()
