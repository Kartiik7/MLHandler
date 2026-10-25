import pandas as pd

from app.services.reporter import generate_report
from app.services.semantic_inferencer import infer_semantic_types_with_confidence


def test_report_contains_expected_counts_and_conversion_sections():
    report = generate_report(
        clean_stats={
            "before_rows": 4,
            "after_rows": 3,
            "duplicates_removed": 1,
            "dropped_columns": ["empty"],
            "imputed": {"age": 2, "city": 1},
            "before_columns": 3,
            "after_columns": 2,
            "missing_before": 3,
            "missing_after": 0,
        },
        type_stats={"conversions": {"age": {"from": "object", "to": "int64"}}},
        rename_map={"old": "new"},
    )
    assert report["rows_before"] == 4
    assert report["rows_after"] == 3
    assert report["duplicates_removed"] == 1
    assert report["columns_dropped"] == ["empty"]
    assert report["missing_filled_total"] == 3
    assert report["missing_filled_per_column"] == {"age": 2, "city": 1}
    assert report["type_conversions"]["age"] == {"from": "object", "to": "int64"}
    assert report["columns_renamed"] == {"old": "new"}
    assert report["columns_before"] == 3 and report["columns_after"] == 2
    assert report["_raw_clean_stats"] == {"missing_before": 3, "missing_after": 0}


def test_semantic_inference_detects_common_and_ambiguous_column_values():
    repeated = lambda values: (values * 9)[:25]
    df = pd.DataFrame({
        "email": repeated(["a@example.com", "b@example.org", None]),
        "phone": repeated(["2125550100", "212-555-0101", "+1 2125550102"]),
        "when": repeated(["2024-01-02", "03/04/2024", "Jan 5, 2024"]),
        "amount": repeated(["$12.50", "EUR 1,200.00", "USD 8"]),
        "completion": repeated(["10%", "55.5%", "100%"]),
        "active": repeated(["yes", "no", "yes"]),
        "customer_code": [f"id-{index}" for index in range(25)],
        "ambiguous": repeated(["red", "blue", "green"]),
        "empty": [None] * 25,
    })
    types, confidence = infer_semantic_types_with_confidence(df)

    assert types == {
        "email": "EMAIL",
        "phone": "PHONE_NUMBER",
        "when": "DATE_STRING",
        "amount": "CURRENCY",
        "completion": "PERCENTAGE",
        "active": "BOOLEAN",
        "customer_code": "CATEGORICAL_HIGH",
        "ambiguous": "UNKNOWN",
        "empty": "UNKNOWN",
    }
    assert confidence["email"] == 1.0
    assert confidence["when"] > 0.7
    assert confidence["amount"] == 1.0
    assert confidence["completion"] == 1.0
    assert confidence["active"] == 0.99
    assert 0.5 < confidence["customer_code"] <= 0.99
    assert confidence["ambiguous"] == 0.4
    assert confidence["empty"] == 0.0
