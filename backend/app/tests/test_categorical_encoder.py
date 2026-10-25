import pandas as pd
import pytest

from app.core.config import get_validated_config
from app.services.categorical_encoder import encode_categoricals


def test_one_hot_and_frequency_encodings_are_reproducibly_recorded():
    frame = pd.DataFrame({"color": ["red", "blue", "red"], "shape": ["round", "square", "round"]})
    one_hot, records = encode_categoricals(frame, {"color": "one-hot"})
    assert "color" not in one_hot.columns
    assert one_hot["color__red"].tolist() == [1, 0, 1]
    assert records[0]["categories"] == ["blue", "red"]

    frequency, records = encode_categoricals(frame, {"shape": "frequency"})
    assert frequency["shape"].tolist() == [2 / 3, 1 / 3, 2 / 3]
    assert records[0]["frequencies"] == {"round": 2 / 3, "square": 1 / 3}


def test_ordinal_encoding_honors_explicit_category_order_and_validates_config():
    frame = pd.DataFrame({"size": ["large", "small", "medium"]})
    encoded, records = encode_categoricals(frame, {"size": {"strategy": "ordinal", "categories": ["small", "medium", "large"]}})
    assert encoded["size"].tolist() == [2, 0, 1]
    assert records[0]["mapping"] == {"small": 0, "medium": 1, "large": 2}
    assert get_validated_config({"encoding": {"size": "one-hot"}})["encoding"] == {"size": "one-hot"}
    with pytest.raises(ValueError, match="encoding"):
        get_validated_config({"encoding": "binary"})
