"""Infer semantic types and a confidence estimate for each dataframe column."""
import re
from typing import Dict, Tuple

import pandas as pd

EMAIL_RE = re.compile(r"^[\w.+-]+@[\w-]+\.[a-z]{2,}$", re.IGNORECASE)
PHONE_RE = re.compile(r"^\+?[\d\s\-().]{7,15}$")
URL_RE = re.compile(r"^https?://", re.IGNORECASE)
CURRENCY_RE = re.compile(r"^\s*(?:[$£€₹¥]|USD\s*|EUR\s*|GBP\s*|INR\s*)?-?\s*\(?\s*[$£€₹¥]?\s*\d[\d,]*(?:\.\d+)?\s*\)?\s*(?:USD|EUR|GBP|INR)?\s*$", re.IGNORECASE)
PERCENT_RE = re.compile(r"^\s*-?\d+(?:\.\d+)?\s*%\s*$")
BOOLEAN_VALUES = {"true", "false", "yes", "no", "y", "n", "0", "1", "on", "off"}


def _match_ratio(series: pd.Series, pattern: re.Pattern) -> float:
    if series.empty:
        return 0.0
    return float(series.astype(str).str.strip().map(lambda value: bool(pattern.match(value))).mean())


def _datetime_ratio(values: pd.Series) -> float:
    strings = values.astype(str).str.strip()
    # Restrict candidates to date-shaped strings; this avoids interpreting arbitrary
    # small integers as nanosecond timestamps.
    shaped = strings.str.contains(r"[-/:T]|\b(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)\b", case=False, regex=True)
    if not shaped.any():
        return 0.0
    try:
        parsed = pd.to_datetime(strings[shaped], errors="coerce", format="mixed", dayfirst=False)
    except TypeError:
        parsed = pd.to_datetime(strings[shaped], errors="coerce", dayfirst=False)
    return float(parsed.notna().sum()) / len(strings)


def infer_semantic_types_with_confidence(df: pd.DataFrame) -> Tuple[Dict[str, str], Dict[str, float]]:
    """Return semantic types and confidence scores without changing legacy type labels."""
    semantic_types: Dict[str, str] = {}
    confidence: Dict[str, float] = {}

    for col in df.columns:
        name = str(col)
        series = df[col]
        non_null = series.dropna()
        lowered_name = name.lower()
        if non_null.empty:
            semantic_types[name], confidence[name] = "UNKNOWN", 0.0
            continue

        if pd.api.types.is_datetime64_any_dtype(series):
            semantic_types[name], confidence[name] = "DATE_STRING", 1.0
            continue

        string_like = pd.api.types.is_object_dtype(series) or pd.api.types.is_string_dtype(series)
        if string_like:
            values = non_null.astype(str).str.strip()
            unique = int(values.nunique())
            ratio = unique / max(1, len(values))
            bool_ratio = float(values.str.lower().isin(BOOLEAN_VALUES).mean())
            if unique <= 2 and bool_ratio == 1.0:
                semantic_types[name], confidence[name] = "BOOLEAN", 0.99
                continue

            candidates = [
                (_match_ratio(values, EMAIL_RE), 0.7, "EMAIL"),
                (_datetime_ratio(values), 0.7, "DATE_STRING"),
                (_match_ratio(values, PHONE_RE), 0.7, "PHONE_NUMBER"),
                (_match_ratio(values, URL_RE), 0.7, "URL"),
                (_match_ratio(values, PERCENT_RE), 0.7, "PERCENTAGE"),
                (_match_ratio(values, CURRENCY_RE), 0.7, "CURRENCY"),
            ]
            accepted = [(score, label) for score, threshold, label in candidates if score >= threshold]
            if accepted:
                score, label = max(accepted, key=lambda item: item[0])
                semantic_types[name], confidence[name] = label, round(score, 4)
                continue

            avg_words = float(values.str.split().str.len().mean())
            if avg_words >= 5.0 or (ratio > 0.5 and avg_words >= 3.0):
                semantic_types[name], confidence[name] = "FREE_TEXT", round(min(0.99, 0.65 + avg_words / 50), 4)
            elif unique < 20 and ratio < 0.1:
                semantic_types[name], confidence[name] = "CATEGORICAL_LOW", round(max(0.55, 1.0 - ratio), 4)
            elif unique >= 20 or ratio >= 0.5:
                semantic_types[name], confidence[name] = "CATEGORICAL_HIGH", round(min(0.99, 0.55 + ratio * 0.4), 4)
            else:
                semantic_types[name], confidence[name] = "UNKNOWN", 0.4
            continue

        if pd.api.types.is_numeric_dtype(series):
            nums = pd.to_numeric(non_null, errors="coerce").dropna()
            if nums.empty:
                semantic_types[name], confidence[name] = "UNKNOWN", 0.0
            elif pd.api.types.is_bool_dtype(series):
                semantic_types[name], confidence[name] = "BOOLEAN", 1.0
            elif nums.between(0, 1).all() and ("percent" in lowered_name or "rate" in lowered_name):
                semantic_types[name], confidence[name] = "PERCENTAGE", 0.9
            elif "lat" in lowered_name and nums.between(-90, 90).all():
                semantic_types[name], confidence[name] = "LATITUDE", 0.9
            elif ("lon" in lowered_name or "lng" in lowered_name) and nums.between(-180, 180).all():
                semantic_types[name], confidence[name] = "LONGITUDE", 0.9
            elif any(token in lowered_name for token in ["price", "cost", "salary", "revenue", "fee"]):
                semantic_types[name], confidence[name] = "CURRENCY", 0.85
            elif pd.api.types.is_integer_dtype(series) and nums.nunique() == len(nums):
                semantic_types[name], confidence[name] = "NUMERIC_ID", 0.8
            else:
                semantic_types[name], confidence[name] = "NUMERIC_CONTINUOUS", 0.95
            continue

        semantic_types[name], confidence[name] = "UNKNOWN", 0.4

    return semantic_types, confidence


def infer_semantic_types(df: pd.DataFrame) -> Dict[str, str]:
    """Backward-compatible semantic type map."""
    return infer_semantic_types_with_confidence(df)[0]
