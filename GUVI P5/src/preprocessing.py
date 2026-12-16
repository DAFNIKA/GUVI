"""Data ingestion, validation, and text preprocessing for Google Maps reviews."""

from __future__ import annotations

import json
import re
from datetime import datetime, timedelta
from io import BytesIO, StringIO
from pathlib import Path
from typing import Any

import pandas as pd

REQUIRED_COLUMNS = ["user", "rating", "date", "review_text"]
OPTIONAL_COLUMNS = ["business_name", "place_id"]

COLUMN_ALIASES: dict[str, str] = {
    "user": "user",
    "author": "user",
    "author_name": "user",
    "reviewer": "user",
    "reviewer_name": "user",
    "name": "user",
    "rating": "rating",
    "stars": "rating",
    "score": "rating",
    "date": "date",
    "iso_date": "date",
    "review_date": "date",
    "published_at": "date",
    "timestamp": "date",
    "review_text": "review_text",
    "review": "review_text",
    "text": "review_text",
    "snippet": "review_text",
    "comment": "review_text",
    "content": "review_text",
    "business_name": "business_name",
    "business": "business_name",
    "place_name": "business_name",
    "store_name": "business_name",
    "competitor": "business_name",
    "place_id": "place_id",
}

_URL_RE = re.compile(r"https?://\S+|www\.\S+", re.IGNORECASE)
_HTML_TAG_RE = re.compile(r"<[^>]+>")
_MULTI_SPACE_RE = re.compile(r"\s+")
_RELATIVE_DATE_RE = re.compile(
    r"^(?:(a|an|\d+)\s+(day|week|month|year)s?\s+ago)$",
    re.IGNORECASE,
)


def clean_review_text(text: Any) -> str:
    """Normalize whitespace, strip HTML/URLs, and keep meaningful punctuation."""
    if text is None or (isinstance(text, float) and pd.isna(text)):
        return ""
    cleaned = str(text)
    cleaned = _HTML_TAG_RE.sub(" ", cleaned)
    cleaned = _URL_RE.sub(" ", cleaned)
    cleaned = cleaned.replace("\r", " ").replace("\n", " ")
    cleaned = _MULTI_SPACE_RE.sub(" ", cleaned).strip()
    return cleaned


def parse_review_date(value: Any, reference_date: datetime | None = None) -> pd.Timestamp:
    """Parse ISO dates, common date strings, and Google Maps relative dates."""
    ref = reference_date or datetime.now()
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return pd.NaT

    text = str(value).strip()
    if not text:
        return pd.NaT

    match = _RELATIVE_DATE_RE.match(text)
    if match:
        qty_raw, unit = match.groups()
        qty = 1 if qty_raw.lower() in {"a", "an"} else int(qty_raw)
        days_map = {
            "day": 1,
            "week": 7,
            "month": 30,
            "year": 365,
        }
        delta_days = qty * days_map[unit.lower()]
        return pd.Timestamp((ref - timedelta(days=delta_days)).date())

    parsed = pd.to_datetime(text, errors="coerce", utc=True)
    if pd.isna(parsed):
        parsed = pd.to_datetime(text, errors="coerce")
    if not pd.isna(parsed) and getattr(parsed, "tzinfo", None) is not None:
        parsed = parsed.tz_localize(None)
    return parsed


def _extract_serpapi_records(payload: dict[str, Any]) -> list[dict[str, Any]]:
    """Flatten SerpAPI google_maps_reviews JSON response into tabular records."""
    place_info = payload.get("place_info") or {}
    default_business = place_info.get("title") or "Uploaded Business"
    default_place_id = place_info.get("place_id") or "custom_place"

    rows: list[dict[str, Any]] = []
    for item in payload.get("reviews", []):
        if not isinstance(item, dict):
            continue
        user_val = item.get("user")
        if isinstance(user_val, dict):
            user_name = user_val.get("name") or "Anonymous"
        else:
            user_name = user_val or item.get("author") or "Anonymous"

        text_val = (
            item.get("review_text")
            or item.get("snippet")
            or item.get("text")
            or (item.get("extracted_snippet") or {}).get("original")
            or ""
        )
        rows.append(
            {
                "user": user_name,
                "rating": item.get("rating"),
                "date": item.get("iso_date") or item.get("date"),
                "review_text": text_val,
                "business_name": item.get("business_name") or default_business,
                "place_id": item.get("place_id") or default_place_id,
            }
        )
    return rows


def load_reviews_from_bytes(file_bytes: bytes, filename: str) -> pd.DataFrame:
    """Load raw CSV or JSON (including SerpAPI schema) bytes into a DataFrame."""
    suffix = Path(filename).suffix.lower()
    if suffix == ".csv":
        return pd.read_csv(BytesIO(file_bytes))
    if suffix == ".json":
        text = file_bytes.decode("utf-8")
        payload = json.loads(text)
        if isinstance(payload, dict) and "reviews" in payload:
            records = _extract_serpapi_records(payload)
            return pd.DataFrame(records)
        if isinstance(payload, list):
            return pd.DataFrame(payload)
        if isinstance(payload, dict):
            return pd.DataFrame([payload])
        raise ValueError("Unsupported JSON structure for reviews.")
    raise ValueError(f"Unsupported file extension '{suffix}'. Please upload CSV or JSON.")


def load_reviews_from_path(path: str | Path) -> pd.DataFrame:
    """Load reviews from a local CSV or JSON file path."""
    file_path = Path(path)
    return load_reviews_from_bytes(file_path.read_bytes(), file_path.name)


def normalize_and_preprocess(
    df: pd.DataFrame,
    default_business_name: str = "Primary Business",
    reference_date: datetime | None = None,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Standardize columns, clean text, parse dates/ratings, and report data quality stats."""
    if df is None or df.empty:
        raise ValueError("The uploaded dataset contains no rows.")

    renamed_cols: dict[str, str] = {}
    for col in df.columns:
        normalized_key = str(col).strip().lower().replace(" ", "_")
        if normalized_key in COLUMN_ALIASES and COLUMN_ALIASES[normalized_key] not in renamed_cols.values():
            renamed_cols[col] = COLUMN_ALIASES[normalized_key]

    working = df.rename(columns=renamed_cols).copy()

    missing = [col for col in ["review_text", "rating"] if col not in working.columns]
    if missing:
        raise ValueError(
            f"Dataset is missing required column(s): {', '.join(missing)}. "
            "Expected columns like user, rating, date, review_text."
        )

    if "user" not in working.columns:
        working["user"] = [f"Customer {idx + 1}" for idx in range(len(working))]
    if "date" not in working.columns:
        working["date"] = pd.Timestamp.now().normalize()
    if "business_name" not in working.columns:
        working["business_name"] = default_business_name
    if "place_id" not in working.columns:
        working["place_id"] = "local_dataset"

    raw_count = len(working)
    working["user"] = working["user"].fillna("Anonymous").astype(str).str.strip()
    working["business_name"] = (
        working["business_name"].fillna(default_business_name).astype(str).str.strip()
    )
    working["place_id"] = working["place_id"].fillna("local_dataset").astype(str).str.strip()

    working["review_text_raw"] = working["review_text"].fillna("").astype(str)
    working["review_text"] = working["review_text_raw"].map(clean_review_text)
    working["rating"] = pd.to_numeric(working["rating"], errors="coerce")

    empty_text_mask = working["review_text"].str.len() == 0
    invalid_rating_mask = working["rating"].isna() | (working["rating"] < 1) | (working["rating"] > 5)

    working = working.loc[~(empty_text_mask | invalid_rating_mask)].copy()
    working["rating"] = working["rating"].round(1)

    working["parsed_date"] = working["date"].apply(
        lambda val: parse_review_date(val, reference_date=reference_date)
    )
    valid_dates = working["parsed_date"].dropna()
    fallback_date = valid_dates.max() if not valid_dates.empty else pd.Timestamp.now().normalize()
    missing_date_count = int(working["parsed_date"].isna().sum())
    working["parsed_date"] = working["parsed_date"].fillna(fallback_date)

    before_dedup = len(working)
    working = working.drop_duplicates(subset=["business_name", "user", "review_text"]).copy()
    duplicates_removed = before_dedup - len(working)

    if working.empty:
        raise ValueError("No valid reviews remained after cleaning and validation.")

    working = working.sort_values("parsed_date").reset_index(drop=True)
    working["week"] = working["parsed_date"].dt.to_period("W").apply(lambda p: p.start_time)
    working["month"] = working["parsed_date"].dt.to_period("M").astype(str)
    working["word_count"] = working["review_text"].str.split().str.len()

    stats = {
        "raw_rows": raw_count,
        "valid_rows": len(working),
        "dropped_empty_or_invalid": raw_count - before_dedup,
        "duplicates_removed": duplicates_removed,
        "imputed_dates": missing_date_count,
        "businesses": sorted(working["business_name"].unique().tolist()),
    }
    return working, stats


def dataframe_to_csv_bytes(df: pd.DataFrame) -> bytes:
    """Serialize a DataFrame to UTF-8 CSV bytes for download."""
    buffer = StringIO()
    df.to_csv(buffer, index=False)
    return buffer.getvalue().encode("utf-8")


def dataframe_to_json_bytes(df: pd.DataFrame) -> bytes:
    """Serialize a DataFrame to pretty UTF-8 JSON bytes for download."""
    export_df = df.copy()
    for col in export_df.columns:
        if pd.api.types.is_datetime64_any_dtype(export_df[col]):
            export_df[col] = export_df[col].dt.strftime("%Y-%m-%d")
    return export_df.to_json(orient="records", indent=2).encode("utf-8")
