import pandas as pd

from app.services.semantic_inferencer import infer_semantic_types, infer_semantic_types_with_confidence


def test_inference_detects_datetime_currency_percentage_boolean_and_high_cardinality():
    frame = pd.DataFrame({
        "when": (["2024-01-02", "Jan 03, 2024", "03/04/2024"] * 34)[:100],
        "amount": (["$1,200.50", "EUR 25.00", "₹300"] * 34)[:100],
        "share": (["12.5%", "0%", "100%"] * 34)[:100],
        "active": (["yes", "no", "yes"] * 34)[:100],
        "customer": [f"customer-{i}" for i in range(100)],
    })
    kinds, confidence = infer_semantic_types_with_confidence(frame)
    assert kinds == {
        "when": "DATE_STRING",
        "amount": "CURRENCY",
        "share": "PERCENTAGE",
        "active": "BOOLEAN",
        "customer": "CATEGORICAL_HIGH",
    }
    assert set(confidence) == set(frame.columns)
    assert all(0 <= score <= 1 for score in confidence.values())
    assert infer_semantic_types(frame) == kinds
