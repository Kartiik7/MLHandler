import pytest

from app.services.upload_validation import sanitize_upload_filename, validate_csv_content


def test_upload_requires_csv_text_content_even_with_csv_extension():
    with pytest.raises(ValueError, match="not a CSV"):
        validate_csv_content(b"<!doctype html><html></html>", "text/csv")
    with pytest.raises(ValueError, match="not a CSV"):
        validate_csv_content(b"a,b\n\x00\x01")


def test_upload_accepts_single_column_and_latin1_csv_text():
    validate_csv_content(b"value\nhello\n", "text/csv")
    validate_csv_content("name\nAndré\n".encode("latin-1"), "text/plain")


def test_filename_is_a_safe_basename():
    assert sanitize_upload_filename(r"..\..\private folder\report.csv") == "report.csv"
    assert sanitize_upload_filename("bad:name.csv") == "bad_name.csv"
