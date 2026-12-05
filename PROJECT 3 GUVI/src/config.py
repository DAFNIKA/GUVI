"""Configuration constants, paths, and domain metadata for EcoType."""

from pathlib import Path

# Project paths
PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data"
DATA_PATH = DATA_DIR / "cover_type.csv"
MODELS_DIR = PROJECT_ROOT / "models"
VIS_DIR = PROJECT_ROOT / "visualizations"
REPORTS_DIR = PROJECT_ROOT / "reports"

# Reproducibility and split settings
RANDOM_STATE = 42
TEST_SIZE = 0.2

# Column definitions
TARGET_COL = "Cover_Type"
CATEGORICAL_COLS = ["Wilderness_Area", "Soil_Type"]
RAW_NUMERIC_COLS = [
    "Elevation",
    "Aspect",
    "Slope",
    "Horizontal_Distance_To_Hydrology",
    "Vertical_Distance_To_Hydrology",
    "Horizontal_Distance_To_Roadways",
    "Hillshade_9am",
    "Hillshade_Noon",
    "Hillshade_3pm",
    "Horizontal_Distance_To_Fire_Points",
]
RAW_FEATURE_COLS = RAW_NUMERIC_COLS + CATEGORICAL_COLS

# Artifact filenames
BEST_MODEL_PATH = MODELS_DIR / "best_model.pkl"
LABEL_ENCODER_PATH = MODELS_DIR / "label_encoder.pkl"
PREPROCESSOR_PATH = MODELS_DIR / "preprocessor_artifacts.pkl"
MODEL_METADATA_PATH = MODELS_DIR / "model_metadata.json"
MODEL_COMPARISON_CSV = REPORTS_DIR / "model_comparison.csv"

# Domain descriptions for Streamlit UI & reporting
WILDERNESS_AREA_MAP = {
    1: "1 - Rawah Wilderness Area",
    2: "2 - Neota Wilderness Area",
    3: "3 - Comanche Peak Wilderness Area",
    4: "4 - Cache la Poudre Wilderness Area",
}

SOIL_TYPE_LIST = [i for i in range(1, 41) if i != 15]  # Soil types present in dataset (1..40, excluding 15)

SOIL_TYPE_MAP = {
    1: "1 - Cathedral family - Rock outcrop complex (extremely stony)",
    2: "2 - Vanet - Ratake families complex (very stony)",
    3: "3 - Haploborolis - Rock outcrop complex (rubbly)",
    4: "4 - Ratake family - Rock outcrop complex (rubbly)",
    5: "5 - Vanet family - Rock outcrop complex (rubbly)",
    6: "6 - Vanet - Wetmore families - Rock outcrop complex (stony)",
    7: "7 - Gothic family",
    8: "8 - Supervisor - Limber families complex",
    9: "9 - Troutville family (very stony)",
    10: "10 - Bullwark - Catamount families - Rock outcrop complex (rubbly)",
    11: "11 - Bullwark - Catamount families - Rock land complex (rubbly)",
    12: "12 - Legault family - Rock land complex (stony)",
    13: "13 - Catamount family - Rock land - Bullwark family complex (rubbly)",
    14: "14 - Pachic Argiborolis - Aquolis complex",
    16: "16 - Cryaquolis - Cryoborolis complex",
    17: "17 - Gateview family - Cryaquolis complex",
    18: "18 - Rogert family (very stony)",
    19: "19 - Typic Cryaquolis - Borohemists complex",
    20: "20 - Typic Cryaquepts - Typic Cryaquolls complex",
    21: "21 - Typic Cryaquolls - Leighcan family, till substratum complex",
    22: "22 - Leighcan family, till substratum (extremely bouldery)",
    23: "23 - Leighcan family, till substratum - Typic Cryaquolls complex",
    24: "24 - Leighcan family (extremely stony)",
    25: "25 - Leighcan family, warm (extremely stony)",
    26: "26 - Granile - Catamount families complex (very stony)",
    27: "27 - Leighcan family, warm - Rock outcrop complex (extremely stony)",
    28: "28 - Leighcan family - Rock outcrop complex (extremely stony)",
    29: "29 - Como - Legault families complex (extremely stony)",
    30: "30 - Como family - Rock land - Legault family complex (extremely stony)",
    31: "31 - Leighcan - Catamount families complex (extremely stony)",
    32: "32 - Catamount family - Rock outcrop - Leighcan family complex (extremely stony)",
    33: "33 - Leighcan - Catamount families - Rock outcrop complex (extremely stony)",
    34: "34 - Cryorthents - Rock land complex (extremely stony)",
    35: "35 - Cryumbrepts - Rock outcrop - Cryaquepts complex",
    36: "36 - Bross family - Rock land - Cryumbrepts complex (extremely stony)",
    37: "37 - Rock outcrop - Cryumbrepts - Cryorthents complex (extremely stony)",
    38: "38 - Leighcan - Moran families - Cryaquolls complex (extremely stony)",
    39: "39 - Moran family - Cryorthents - Leighcan family complex (extremely stony)",
    40: "40 - Moran family - Cryorthents - Rock land complex (extremely stony)",
}

COVER_TYPE_INFO = {
    "Spruce/Fir": "High-elevation subalpine coniferous forest dominated by Engelmann spruce and subalpine fir.",
    "Lodgepole Pine": "Mid-to-high elevation montane forest thriving after fire disturbance in cool, dry soils.",
    "Ponderosa Pine": "Lower-elevation warm, dry montane forest tolerant of frequent low-intensity wildfires.",
    "Cottonwood/Willow": "Riparian woodland found near streams and rivers at lower elevations with high moisture.",
    "Aspen": "Deciduous broadleaf forest occurring on moist montane slopes and transitional elevation bands.",
    "Douglas-fir": "Mid-elevation coniferous forest preferring moderate slopes and balanced moisture conditions.",
    "Krummholz": "Dwarfed, wind-sculpted treeline vegetation surviving extreme high-altitude alpine conditions.",
}
