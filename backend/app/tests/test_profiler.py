import pandas as pd
import pytest

from app.services.profiler import profile_dataframe


def test_profile_contains_column_stats_and_semantic_type():
    frame = pd.DataFrame({"age": [10, 20, None], "kind": ["a", "a", "b"]})
    result = profile_dataframe(frame, semantic_types={"age": "numeric"})
    assert result["n_rows"] == 3
    assert result["columns"]["age"]["missing_count"] == 1
    assert result["columns"]["age"]["semantic_type"] == "numeric"
    assert result["columns"]["age"]["median"] == 15


def test_profile_correlation_for_numeric_columns():
    frame = pd.DataFrame({"a": [1, 2, 3], "b": [2, 4, 6]})
    result = profile_dataframe(frame)
    assert result["correlation"]["columns"] == ["a", "b"]
    assert result["correlation"]["matrix"][0][1] == 1.0


def test_profile_rejects_non_dataframe():
    with pytest.raises(TypeError):
        profile_dataframe([1, 2, 3])
