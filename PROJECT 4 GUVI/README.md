# 💎 Diamond Dynamics: Price Prediction and Market Segmentation

An end-to-end machine learning, deep learning (PyTorch ANN), clustering, and Streamlit analytics project for predicting diamond prices in **INR** and segmenting diamonds into meaningful luxury market tiers.

## Project Structure

- `diamond_dynamics.ipynb` — Full executed Jupyter Notebook covering data cleaning, IQR/Z-score outlier handling, skewness treatment (`log1p`), EDA visualizations, feature engineering, feature selection (VIF + Random Forest Importance), 5 ML regression models + PyTorch ANN, K-Means clustering + PCA (2D/3D), and cluster profiling.
- `train_models.py` — Standalone reproducible training pipeline that saves model bundles into `models/`.
- `app.py` — Interactive Streamlit web application for real-time diamond price prediction (INR), market segment classification, and PCA visual insights.
- `data/diamonds.csv` — Raw Diamonds dataset (`53,940` rows × `10` features).
- `models/` — Saved `.pkl` / `.pt` artifacts and evaluation tables (`best_regression_model.pkl`, `best_clustering_model.pkl`, `ann_model.pt`, `model_comparison.csv`, `cluster_profiles.csv`, `clustering_k_scores.csv`).
- `requirements.txt` — Python dependencies.

## Quickstart

1. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```
2. (Optional) Re-train models from scratch:
   ```bash
   python train_models.py
   ```
3. Launch the Streamlit web app:
   ```bash
   streamlit run app.py
   ```
