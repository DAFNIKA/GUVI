# EcoType: Forest Cover Type Prediction Using Machine Learning

An end-to-end Machine Learning and Streamlit web application for classifying dominant forest cover types across 7 ecological categories from cartographic and geospatial variables.

## Project Structure

```text
EcoType/
├── app.py                          # Interactive Streamlit UI (Prediction + EDA + Model Evaluation)
├── run_pipeline.py                 # End-to-end training, tuning, evaluation & report pipeline
├── requirements.txt                # Project Python dependencies
├── data/
│   └── cover_type.csv              # Forest Cover Type dataset (145,890 rows × 13 columns)
├── src/
│   ├── config.py                   # Paths, random seed (42), feature lists & domain metadata
│   ├── data_preprocessing.py       # Imputation, IQR/Z-score outlier audit, skewness transforms, feature engineering & encoders
│   ├── eda.py                      # Univariate, bivariate, correlation & categorical EDA visualizations
│   ├── model_training.py           # Feature selection, RandomOverSampler, 5-model training & RandomizedSearchCV tuning
│   └── inference.py                # Reusable inference module with LabelEncoder inverse_transform
├── models/                         # Saved .pkl artifacts (best_model.pkl, label_encoder.pkl, preprocessor_artifacts.pkl)
├── visualizations/                 # Saved EDA, feature importance, comparison & confusion matrix plots
├── reports/
│   ├── Project_Summary_Report.md   # Comprehensive technical report generated from pipeline results
│   └── model_comparison.csv        # Hold-out test metrics across all evaluated models
└── tests/
    └── test_pipeline.py            # Automated tests for dataset schema, preprocessing consistency & inference
```

## Quick Start

1. **Install dependencies:**
   ```bash
   pip install -r requirements.txt
   ```

2. **Run the complete ML workflow (EDA, preprocessing, training, tuning, evaluation):**
   ```bash
   python run_pipeline.py
   ```

3. **Run automated tests:**
   ```bash
   pytest -v
   ```

4. **Launch the Streamlit application:**
   ```bash
   streamlit run app.py
   ```
