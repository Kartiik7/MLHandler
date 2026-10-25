import pytest
import pandas as pd

from app.services.loader import load_csv


def test_valid_csv_load(tmp_path):
	p = tmp_path / "good.csv"
	p.write_text("a,b\n1,2\n3,4", encoding="utf-8")

	df, meta = load_csv(str(p))
	assert isinstance(df, pd.DataFrame)
	assert meta["rows"] == 2
	assert meta["columns"] == 2
	assert meta["encoding"] in ("utf-8", "latin-1")


def test_empty_file_raises(tmp_path):
	p = tmp_path / "empty.csv"
	p.write_text("", encoding="utf-8")

	with pytest.raises(ValueError) as ei:
		load_csv(str(p))
	assert "empty" in str(ei.value).lower()


def test_invalid_format_raises(tmp_path):
	# Write content that will cause the CSV parser to fail (unterminated quote)
	p = tmp_path / "bad.csv"
	p.write_text('"', encoding="utf-8")

	with pytest.raises(ValueError) as ei:
		load_csv(str(p))

	# Loader should report it tried encodings and include last error
	assert "Failed to read CSV; tried encodings" in str(ei.value)


def test_missing_file_raises(tmp_path):
	with pytest.raises(ValueError, match="File not found"):
		load_csv(str(tmp_path / "missing.csv"))


def test_all_missing_csv_raises(tmp_path):
	p = tmp_path / "missing-values.csv"
	p.write_text("a,b\n,\n,", encoding="utf-8")
	with pytest.raises(ValueError, match="only missing"):
		load_csv(str(p))


def test_single_column_and_duplicate_headers_are_preserved_uniquely(tmp_path):
	p = tmp_path / "duplicates.csv"
	p.write_text("value,value,value_1\n1,2,3\n", encoding="utf-8")
	df, meta = load_csv(str(p))
	assert df.columns.tolist() == ["value", "value_1", "value_1_1"]
	assert df.iloc[0].tolist() == [1, 2, 3]
	assert meta["duplicate_headers_renamed"] == 1

	p = tmp_path / "one-column.csv"
	p.write_text("value\nhello\n", encoding="utf-8")
	df, meta = load_csv(str(p))
	assert df.shape == (1, 1)
	assert meta["columns"] == 1


def test_header_only_file_returns_clear_no_rows_error(tmp_path):
	p = tmp_path / "header-only.csv"
	p.write_text("value\n", encoding="utf-8")
	with pytest.raises(ValueError, match="no data rows"):
		load_csv(str(p))


def test_mixed_utf8_and_latin1_rows_repair_utf8_text(tmp_path):
	p = tmp_path / "mixed.csv"
	p.write_bytes(b"name\nJos\xc3\xa9\nAndr\xe9\n")
	df, meta = load_csv(str(p))
	assert df["name"].tolist() == ["José", "André"]
	assert meta["encoding_repairs"] == 1


def test_very_wide_csv_reports_width_without_losing_columns(tmp_path):
	p = tmp_path / "wide.csv"
	columns = [f"c{i}" for i in range(1001)]
	p.write_text(",".join(columns) + "\n" + ",".join("1" for _ in columns) + "\n", encoding="utf-8")
	df, meta = load_csv(str(p))
	assert df.shape == (1, 1001)
	assert meta["wide_dataset"] is True
