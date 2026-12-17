"""CSV loading utility for MLHandler.

Responsibilities:
- Load CSV into a pandas DataFrame
- Try multiple encodings (fallback)
- Reject empty files or files with no rows/columns

This module only handles loading/validation — no cleaning logic.
"""
from typing import List, Optional, Tuple, Dict, Any
import csv
import os
import pandas as pd
from app.core.config import CSV_READ_CHUNKSIZE, LARGE_FILE_THRESHOLD_BYTES


def _unique_headers(headers: List[str]) -> List[str]:
	seen = set()
	result = []
	for raw in headers:
		base = str(raw).strip() or "column"
		candidate = base
		suffix = 1
		while candidate in seen:
			candidate = f"{base}_{suffix}"
			suffix += 1
		seen.add(candidate)
		result.append(candidate)
	return result


def _repair_mojibake(value):
	if not isinstance(value, str) or not any(marker in value for marker in ("Ã", "Â", "â€", "ðŸ")):
		return value
	try:
		return value.encode("latin-1").decode("utf-8")
	except (UnicodeEncodeError, UnicodeDecodeError):
		return value


def load_csv(path: str, encodings: Optional[List[str]] = None) -> Tuple[pd.DataFrame, Dict[str, Any]]:
	"""Load a CSV file into a pandas DataFrame with encoding fallback.

	Args:
		path: Path to the CSV file.
		encodings: Optional list of encodings to try (in order). If not
			provided, callers should pass their defaults (e.g. from config).

	Raises:
		ValueError: for missing file, empty file, unreadable file, or invalid dataframe.

	Returns:
		Tuple of (DataFrame, metadata) where metadata includes `rows`, `columns`, and `encoding`.
	"""
	if not os.path.exists(path):
		raise ValueError(f"File not found: {path}")

	if os.path.getsize(path) == 0:
		raise ValueError("Uploaded file is empty")
	if os.path.getsize(path) > LARGE_FILE_THRESHOLD_BYTES:
		raise ValueError(
			f"CSV exceeds the configured processing limit of "
			f"{LARGE_FILE_THRESHOLD_BYTES // (1024 * 1024)} MB"
		)

	tried: List[str] = []
	encs = list(encodings) if encodings else ["utf-8", "latin-1"]
	last_exc: Optional[Exception] = None
	for enc in encs:
		tried.append(enc)
		try:
			with open(path, "r", encoding=enc, newline="") as source:
				header = next(csv.reader(source))
			if not header:
				last_exc = ValueError("CSV contains no columns")
				continue
			headers = _unique_headers(header)
			chunks = pd.read_csv(
				path,
				encoding=enc,
				header=0,
				names=headers,
				low_memory=False,
				chunksize=CSV_READ_CHUNKSIZE,
			)
			frames = list(chunks)
			if not frames:
				last_exc = ValueError("CSV contains header but no data rows")
				continue
			df = pd.concat(frames, ignore_index=True)
		except UnicodeDecodeError as exc:
			last_exc = exc
			continue
		except Exception as exc:
			last_exc = exc
			continue

		if df is None:
			raise ValueError(f"Failed to read CSV with encoding {enc}")

		# Basic structural checks
		rows, cols = df.shape
		if cols == 0:
			raise ValueError(f"CSV contains no columns: {path}")
		if rows == 0:
			raise ValueError(f"CSV contains header but no data rows: {path}")

		# Normalize empty strings to NA and check for all-missing
		df = df.replace(r'^\s*$', pd.NA, regex=True)
		repairs = 0
		for col in df.select_dtypes(include=["object", "string"]).columns:
			original = df[col]
			repaired = original.map(_repair_mojibake)
			repairs += int((original.astype(str) != repaired.astype(str)).sum())
			df[col] = repaired
		if df.isna().all().all():
			raise ValueError(f"CSV contains only missing values (all cells are null/empty): {path}")

		metadata: Dict[str, Any] = {
			"rows": rows, "columns": cols, "encoding": enc,
			"duplicate_headers_renamed": len(header) - len(set(header)),
			"encoding_repairs": repairs,
			"wide_dataset": cols >= 1000,
		}
		return df, metadata

	# If we reach here, all encodings failed
	if isinstance(last_exc, ValueError) and str(last_exc).startswith("CSV contains header but no data rows"):
		raise last_exc
	raise ValueError(f"Failed to read CSV; tried encodings: {tried}. Last error: {last_exc}")
