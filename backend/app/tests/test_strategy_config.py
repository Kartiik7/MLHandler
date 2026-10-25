import pandas as pd
import pytest

from app.core.config import get_validated_config
from app.services.cleaner import clean_dataframe
from app.services.outlier_detector import handle_outliers


def test_per_column_imputation_strategies():
    config = get_validated_config({
        "imputation": {
            "numeric": "mean",
            "category": {"strategy": "constant", "value": "missing"},
            "remove_me": "drop",
        }
    })
    frame = pd.DataFrame({"numeric": [1.0, None, 5.0], "category": ["a", None, "b"], "remove_me": [1, None, 3]})
    cleaned, stats = clean_dataframe(frame, config)
    assert cleaned["numeric"].iloc[1] == 3.0
    assert cleaned["category"].iloc[1] == "missing"
    assert "remove_me" not in cleaned
    assert stats["imputed"] == {"numeric": 1, "category": 1}


@pytest.mark.parametrize("key,value", [("scaling", "robust"), ("outlier_handling", "winsorize")])
def test_invalid_transformation_config_has_actionable_error(key, value):
    with pytest.raises(ValueError, match=key):
        get_validated_config({key: value})


def test_config_rejects_unknown_keys():
    with pytest.raises(ValueError, match="unknown_option"):
        get_validated_config({"unknown_option": True})


def test_outlier_clip_and_flag_options():
    frame = pd.DataFrame({"x": [1, 2, 3, 100]})
    clipped, counts = handle_outliers(frame, "clip")
    assert counts["x"] == 1
    assert clipped["x"].max() < 100
    flagged, _ = handle_outliers(frame, "flag")
    assert flagged["x_outlier"].tolist() == [False, False, False, True]
