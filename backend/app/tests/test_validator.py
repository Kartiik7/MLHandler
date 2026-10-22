import pandas as pd
import pytest

from app.services.validator import DatasetValidationError, validate_dataframe, validate_schema


def test_validate_dataframe_renames_duplicates():
    frame = pd.DataFrame([[1, 2]], columns=["value", "value"])
    validated, rename_map = validate_dataframe(frame)
    assert list(validated.columns) == ["value", "value_1"]
    assert rename_map == {"value": "value_1"}


@pytest.mark.parametrize(
    "frame, message",
    [
        (pd.DataFrame({"": [1]}), "Empty column"),
        (pd.DataFrame({"empty": [None, None]}), "Completely empty"),
        (pd.DataFrame({"value": []}), "Completely empty"),
    ],
)
def test_validate_dataframe_rejects_invalid_shapes(frame, message):
    with pytest.raises(DatasetValidationError, match=message):
        validate_dataframe(frame)


def test_validate_schema_reports_required_types_and_ranges():
    frame = pd.DataFrame({"age": [1, None], "name": [1, 2]})
    issues = validate_schema(
        frame,
        {
            "fields": {
                "age": {"required": True, "type": "numeric", "min": 2},
                "name": {"type": "string"},
                "missing": {"required": True},
            }
        },
    )
    assert any(issue["column"] == "missing" for issue in issues)
    assert any("missing values" in issue["issue"] for issue in issues)
    assert any("below minimum" in issue["issue"] for issue in issues)
    assert any(issue["column"] == "name" for issue in issues)