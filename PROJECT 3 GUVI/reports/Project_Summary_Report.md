# EcoType: Forest Cover Type Prediction — Project Summary Report

## 1. Dataset Overview & Data Understanding
- **Dataset Shape:** 145,890 rows × 13 columns
- **Missing Values:** 0 across all columns
- **Duplicate Rows:** 0
- **Target Variable:** `Cover_Type` (7 forest cover classes)

### Class Distribution (Raw Dataset)
| Cover Type | Count | Share (%) |
|---|---:|---:|
| Lodgepole Pine | 103,071 | 70.65% |
| Spruce/Fir | 31,110 | 21.32% |
| Aspen | 3,069 | 2.10% |
| Krummholz | 2,160 | 1.48% |
| Ponderosa Pine | 2,160 | 1.48% |
| Douglas-fir | 2,160 | 1.48% |
| Cottonwood/Willow | 2,160 | 1.48% |

The dataset exhibits substantial class imbalance: **Lodgepole Pine** accounts for ~70.65% of samples while minority classes (**Cottonwood/Willow**, **Douglas-fir**, **Ponderosa Pine**, **Krummholz**) each represent only ~1.48%.

---

## 2. Data Cleaning, Outlier Detection & Skewness Transformation
- **Missing Value Handling:** Reusable median (numeric) and mode (categorical) imputation fitted strictly on the training split (`80%` stratified train / `20%` hold-out test).
- **Outlier Detection:** Evaluated via both **IQR (1.5×)** and **Z-score (|z| > 3)** on numeric cartographic features, followed by extreme winsorization (`3.0 × IQR`) fitted on training data to cap extreme anomalies while preserving authentic alpine terrain extremes.

### Outlier Audit (Raw Numeric Features)
| Feature                            |   Q1 |   Q3 |   IQR |   IQR_Outliers_1.5x |   IQR_Outliers_Pct |   ZScore_Outliers_3std |   ZScore_Outliers_Pct |
|:-----------------------------------|-----:|-----:|------:|--------------------:|-------------------:|-----------------------:|----------------------:|
| Elevation                          | 2747 | 3004 |   257 |                4448 |               3.05 |                   2120 |                  1.45 |
| Aspect                             |   54 |  217 |   163 |                   0 |               0    |                      0 |                  0    |
| Slope                              |    7 |   15 |     8 |                3385 |               2.32 |                   1663 |                  1.14 |
| Horizontal_Distance_To_Hydrology   |   95 |  362 |   267 |                2473 |               1.7  |                   1400 |                  0.96 |
| Vertical_Distance_To_Hydrology     |    7 |   51 |    44 |                7123 |               4.88 |                   2897 |                  1.99 |
| Horizontal_Distance_To_Roadways    | 1848 | 4673 |  2825 |                   0 |               0    |                      0 |                  0    |
| Hillshade_9am                      |  207 |  232 |    25 |                5242 |               3.59 |                   2295 |                  1.57 |
| Hillshade_Noon                     |  216 |  236 |    20 |                3211 |               2.2  |                   1518 |                  1.04 |
| Hillshade_3pm                      |  121 |  159 |    38 |                3087 |               2.12 |                    968 |                  0.66 |
| Horizontal_Distance_To_Fire_Points | 1608 | 4478 |  2870 |                   0 |               0    |                      0 |                  0    |

- **Skewness Treatment:** Features with `|skew| > 0.75` on the training split were transformed using:
  - `log1p`: `Slope`, `Horizontal_Distance_To_Hydrology`, `Euclidean_Distance_To_Hydrology`, `Hydro_Road_Ratio`
  - `Yeo-Johnson PowerTransformer`: `Vertical_Distance_To_Hydrology`, `Hillshade_9am`, `Hillshade_Noon`, `Hydrology_Elevation_Diff`, `Mean_Hillshade`

### Skewness Before vs. After Transformation
| Feature | Skewness Before | Skewness After |
|---|---:|---:|
| `Aspect` | 0.689 | 0.689 |
| `Aspect_Cos` | -0.379 | -0.379 |
| `Aspect_Sin` | -0.679 | -0.679 |
| `Elevation` | -0.667 | -0.667 |
| `Euclidean_Distance_To_Hydrology` | 0.976 | -2.169 |
| `Hillshade_3pm` | -0.159 | -0.159 |
| `Hillshade_9am` | -1.185 | -0.106 |
| `Hillshade_9am_3pm_Diff` | -0.443 | -0.443 |
| `Hillshade_Noon` | -0.843 | -0.029 |
| `Hillshade_Noon_9am_Diff` | 0.284 | 0.284 |
| `Horizontal_Distance_To_Fire_Points` | 0.365 | 0.365 |
| `Horizontal_Distance_To_Hydrology` | 0.988 | -2.151 |
| `Horizontal_Distance_To_Roadways` | -0.059 | -0.059 |
| `Hydro_Road_Ratio` | 1.721 | 1.533 |
| `Hydrology_Elevation_Diff` | -0.750 | 0.057 |
| `Mean_Hillshade` | -1.009 | -0.046 |
| `Road_Fire_Diff` | 0.019 | 0.019 |
| `Road_Fire_Mean` | -0.108 | -0.108 |
| `Slope` | 0.902 | -0.696 |
| `Vertical_Distance_To_Hydrology` | 1.435 | 0.213 |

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
- **Feature Selection:** VarianceThreshold (`1e-4`) + Baseline Random Forest importance threshold (`>= 0.0005`) retained **46 of 63** total features, pruning rare low-signal soil indicators to improve efficiency.

### Top 10 Most Important Features
| Rank | Feature | Gini Importance |
|---:|---|---:|
| 1 | `Elevation` | 0.1429 |
| 2 | `Hydrology_Elevation_Diff` | 0.1399 |
| 3 | `Road_Fire_Mean` | 0.0816 |
| 4 | `Horizontal_Distance_To_Roadways` | 0.0713 |
| 5 | `Road_Fire_Diff` | 0.0655 |
| 6 | `Horizontal_Distance_To_Fire_Points` | 0.0611 |
| 7 | `Wilderness_Area_1` | 0.0433 |
| 8 | `Hydro_Road_Ratio` | 0.0337 |
| 9 | `Vertical_Distance_To_Hydrology` | 0.0295 |
| 10 | `Euclidean_Distance_To_Hydrology` | 0.0295 |

- **Class Imbalance Handling:** Applied `RandomOverSampler(random_state=42)` exclusively on the **training split**, balancing all 7 classes equally without leaking synthetic/duplicated samples into the hold-out test set:

| Cover Type | Balanced Training Count |
|---|---:|
| Aspen | 82,457 |
| Cottonwood/Willow | 82,457 |
| Douglas-fir | 82,457 |
| Krummholz | 82,457 |
| Lodgepole Pine | 82,457 |
| Ponderosa Pine | 82,457 |
| Spruce/Fir | 82,457 |

---

## 5. Model Comparison, Hyperparameter Tuning & Final Evaluation
Evaluated **5 classification algorithms** plus the **tuned best model** on the untouched **20% stratified hold-out test set** (29,178 samples):

| Model                     |   Accuracy |   Precision_Weighted |   Recall_Weighted |   F1_Weighted |   F1_Macro |   Train_Time_Sec |
|:--------------------------|-----------:|---------------------:|------------------:|--------------:|-----------:|-----------------:|
| Random Forest (Tuned)     |     0.9706 |               0.971  |            0.9706 |        0.9707 |     0.9338 |          1214.33 |
| Random Forest             |     0.9645 |               0.9646 |            0.9645 |        0.9645 |     0.9265 |            60.08 |
| XGBoost                   |     0.9542 |               0.9567 |            0.9542 |        0.9549 |     0.9241 |           123.26 |
| Decision Tree             |     0.9456 |               0.9454 |            0.9456 |        0.9455 |     0.8682 |            21.73 |
| K-Nearest Neighbors (KNN) |     0.8906 |               0.9042 |            0.8906 |        0.8942 |     0.8316 |             0.51 |
| Logistic Regression       |     0.6763 |               0.7821 |            0.6763 |        0.711  |     0.6588 |           157.07 |

### Hyperparameter Tuning (`RandomizedSearchCV`, 3-Fold Stratified CV)
- **Selected Base Architecture:** `Random Forest`
- **Best Hyperparameters:** `{'n_estimators': 300, 'min_samples_split': 2, 'min_samples_leaf': 1, 'max_features': 0.6, 'max_depth': 30}`
- **3-Fold CV Accuracy (Tuning Fold):** `0.9844`
- **Final Winning Model Deployed:** **`Random Forest (Tuned)`**
  - **Hold-out Test Accuracy:** `0.9706`
  - **Hold-out Weighted F1:** `0.9707`
  - **Hold-out Macro F1:** `0.9338`

### Final Classification Report (Hold-out Test Set)
```text
                   precision    recall  f1-score   support

            Aspen     0.8880    0.9430    0.9147       614
Cottonwood/Willow     0.9565    0.9676    0.9620       432
      Douglas-fir     0.8646    0.9167    0.8899       432
        Krummholz     0.9298    0.9815    0.9550       432
   Lodgepole Pine     0.9868    0.9792    0.9830     20614
   Ponderosa Pine     0.8840    0.8819    0.8830       432
       Spruce/Fir     0.9439    0.9542    0.9490      6222

         accuracy                         0.9706     29178
        macro avg     0.9220    0.9463    0.9338     29178
     weighted avg     0.9710    0.9706    0.9707     29178

```

---

## 6. Key Ecological & Modeling Insights
1. **Elevation is the dominant ecological predictor**, clearly stratifying alpine `Krummholz` (>3,200 m), subalpine `Spruce/Fir`, mid-montane `Lodgepole Pine`, and lower-elevation `Ponderosa Pine` and riparian `Cottonwood/Willow`.
2. **Engineered hydrology and proximity features** (`Hydrology_Elevation_Diff`, `Euclidean_Distance_To_Hydrology`, `Road_Fire_Mean`, `Road_Fire_Diff`) consistently rank among the top predictors alongside `Elevation`.
3. **Tree ensemble methods (Random Forest and XGBoost)** substantially outperform linear (`Logistic Regression`) and distance-based (`KNN`) baselines due to complex non-linear interactions between elevation bands, soil types, and wilderness zones.
4. **Oversampling the training split** substantially boosts Macro-F1 across minority classes (`Cottonwood/Willow`, `Douglas-fir`, `Ponderosa Pine`, `Krummholz`) while maintaining high overall accuracy.
