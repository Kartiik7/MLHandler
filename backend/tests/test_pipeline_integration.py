import os

import pandas as pd

from app.services.pipeline import process_csv


def test_pipeline_integration_maps_schema_aliases(monkeypatch, tmp_path):
    frame = pd.DataFrame({
        "ram": [8, 16, 4, 32],
        "WEIGHT": [1.83, 2.1, 1.5, 2.5],
        "Company": ["Dell", "HP", "Lenovo", "Apple"],
        "product_price": [500, 800, 600, 1200],
    })
    input_path = tmp_path / "input.csv"
    frame.to_csv(input_path, index=False)
    output_path = tmp_path / "cleaned.csv"

    import app.services.pipeline as pipeline

    def local_mkstemp(suffix=""):
        path = tmp_path / f"generated{suffix}"
        fd = os.open(path, os.O_CREAT | os.O_RDWR)
        return fd, str(path)

    monkeypatch.setattr(pipeline.tempfile, "mkstemp", local_mkstemp)
    schema = {
        "fields": {
            "Ram": {"aliases": ["ram"], "type": "numeric"},
            "Weight": {"aliases": ["weight", "WEIGHT"], "type": "numeric"},
            "Company": {"aliases": ["company"], "type": "categorical"},
            "Price": {"aliases": ["price", "product_price"], "type": "numeric"},
        }
    }

    generated_path, report = process_csv(str(input_path), {"schema": schema})

    try:
        output = pd.read_csv(generated_path)
        assert output.columns.tolist() == ["Ram", "Weight", "Company", "Price"]
        assert report["field_mapping"]["mapped_count"] == 4
    finally:
        if os.path.exists(generated_path):
            os.remove(generated_path)
