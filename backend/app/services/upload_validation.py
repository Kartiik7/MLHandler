"""Validation for untrusted uploaded CSV content and display filenames."""
import csv
import io
import re
from pathlib import PurePosixPath


ALLOWED_CSV_MEDIA_TYPES = {
    "text/csv",
    "application/csv",
    "application/vnd.ms-excel",
    "text/plain",
    "application/octet-stream",
}
_BINARY_MAGICS = (b"%PDF-", b"PK\x03\x04", b"\x89PNG\r\n\x1a\n", b"GIF87a", b"GIF89a", b"MZ")
_CONTROL_BYTES = set(range(0, 9)) | {11, 12} | set(range(14, 32))


def sanitize_upload_filename(filename: str | None) -> str:
    """Keep only a short basename with filesystem-safe characters."""
    raw = (filename or "upload.csv").replace("\\", "/")
    basename = PurePosixPath(raw).name
    safe = "".join(ch if (ch.isalnum() or ch in "._-") else "_" for ch in basename)
    safe = safe.strip("._-")[:180]
    if not safe or safe in {".", ".."}:
        safe = "upload.csv"
    if not safe.lower().endswith(".csv"):
        safe = f"{safe}.csv"
    return safe


def validate_csv_content(content: bytes, content_type: str | None = None) -> None:
    """Reject binary/non-CSV payloads using bytes and a CSV text parse check."""
    if not content:
        raise ValueError("Uploaded file is empty")
    media_type = (content_type or "").split(";", 1)[0].strip().lower()
    if media_type and media_type not in ALLOWED_CSV_MEDIA_TYPES:
        raise ValueError("Uploaded file content type must be CSV or plain text")
    if b"\x00" in content or content.startswith(_BINARY_MAGICS):
        raise ValueError("Uploaded file content is not a CSV text file")
    sample = content[:65536]
    if any(byte in _CONTROL_BYTES for byte in sample):
        raise ValueError("Uploaded file contains binary control bytes")
    try:
        text = sample.decode("utf-8-sig")
    except UnicodeDecodeError:
        text = sample.decode("latin-1")
    normalized = text.lstrip().lower()
    if normalized.startswith(("<!doctype html", "<html", "<?xml", "{\\rtf")):
        raise ValueError("Uploaded file content is not a CSV text file")
    try:
        rows = csv.reader(io.StringIO(text), strict=False)
        first_row = next((row for row in rows if row), None)
    except csv.Error as exc:
        raise ValueError(f"Uploaded file is not valid CSV text: {exc}") from exc
    if first_row is None or not any(cell.strip() for cell in first_row):
        raise ValueError("Uploaded file contains no CSV header")

