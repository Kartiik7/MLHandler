import pandas as pd

from app.services.type_fixer import convert_units


def test_unit_standardization_converts_values_to_gigabytes():
    frame = pd.DataFrame({"Memory": ["512GB SSD", "1TB", "256GB", "128000MB"]})
    fields = {
        "Memory": {
            "type": "numeric",
            "unit": "GB",
            "unit_standardization": True,
            "unit_pattern": r"(\d+\.?\d*)\s*(MB|GB|TB)",
        }
    }

    converted, stats = convert_units(frame, fields)

    assert converted["Memory"].tolist() == [512, 1024, 256, 125]
    assert stats["unit_conversions"]["Memory"]["converted_count"] == 4
