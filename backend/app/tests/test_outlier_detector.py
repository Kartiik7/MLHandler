import pandas as pd
import pytest

from app.services.outlier_detector import detect_outliers_iqr, get_outlier_summary, remove_outliers_iqr


def test_detect_and_remove_iqr_outliers():
    frame = pd.DataFrame({"value": [1, 2, 3, 4, 100], "label": list("abcde")})
    detected = detect_outliers_iqr(frame)
    assert detected["value"] == [4]
    assert len(remove_outliers_iqr(frame)) == 4


def test_outlier_summary_and_non_numeric_columns():
    frame = pd.DataFrame({"value": [1, 2, 3, 4, 100], "label": list("abcde")})
    summary = get_outlier_summary(frame, detect_outliers_iqr(frame))
    assert summary["value"]["outlier_count"] == 1
    assert "label" not in summary


def test_outlier_rejects_non_dataframe():
    with pytest.raises(TypeError):
        detect_outliers_iqr([1, 2, 3])
