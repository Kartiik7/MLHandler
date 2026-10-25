import subprocess
import sys
import uuid

import pandas as pd
from pandas.testing import assert_frame_equal
from fastapi.testclient import TestClient

from app.api import routes
from app.main import app
from app.services.reproduction import build_reproduction_script
from app.services.storage import LocalStorage
from app.tasks import process_csv_task


def test_reproduction_download_executes_to_pipeline_output(monkeypatch, tmp_path):
    storage = LocalStorage(str(tmp_path / "storage"))
    task_id = str(uuid.uuid4())
    upload_key = "uploads/original.csv"
    original_path = tmp_path / "original.csv"
    original_path.write_text(
        "amount,category\n1,A\n2,B\n3,A\n100,B\n,A\n",
        encoding="utf-8",
    )
    storage.put_bytes(upload_key, original_path.read_bytes())
    output_dir = tmp_path / "artifacts"
    output_dir.mkdir()

    import app.tasks as task_module

    monkeypatch.setattr(task_module, "storage", storage)
    monkeypatch.setattr(task_module, "TEMP_DIR", str(output_dir))
    monkeypatch.setattr(
        task_module,
        "temporary_path",
        lambda suffix="": str(tmp_path / f"input-{uuid.uuid4().hex}{suffix}"),
    )
    monkeypatch.setattr(routes, "storage", storage)
    monkeypatch.setattr(routes, "storage_path", lambda key: str(storage._path(key)))

    config = {
        "imputation": {"amount": "median"},
        "outlier_handling": "clip",
        "outlier_threshold": 1.5,
        "scaling": "standard",
        "encoding": {"category": "one-hot"},
    }
    result = process_csv_task.apply(
        args=[upload_key, "original.csv", config],
        task_id=task_id,
    )
    assert result.successful(), result.result

    with TestClient(app) as client:
        response = client.get(f"/reproduce/{task_id}")
    assert response.status_code == 200
    script_path = tmp_path / "reproduce.py"
    output_path = tmp_path / "reproduced.csv"
    script_path.write_bytes(response.content)
    subprocess.run(
        [sys.executable, str(script_path), str(original_path), str(output_path)],
        check=True,
        cwd=tmp_path,
        capture_output=True,
        text=True,
    )

    pipeline_output = pd.read_csv(storage._path(f"{task_id}.csv"))
    reproduced_output = pd.read_csv(output_path)
    assert_frame_equal(reproduced_output, pipeline_output)


def test_reproduction_script_treats_hostile_column_name_as_data(tmp_path):
    hostile = "a'); import os; os.system('x') #"
    source = tmp_path / "hostile.csv"
    source.write_text(f'"{hostile}",label\n1,A\n2,B\n', encoding="utf-8")
    script = build_reproduction_script(
        {
            "events": [
                {"action": "file_loaded", "details": {"columns": [hostile, "label"]}},
                {"action": "types_converted", "details": {"conversions": {hostile: {"action": "none"}}}},
                {"action": "nulls_imputed", "details": {"dropped_columns": []}},
            ]
        },
        {
            "config_used": {
                "imputation": {
                    "unused": {
                        "strategy": "constant",
                        "value": "x'); __import__('os').system('x') #",
                    }
                }
            },
            "load_metadata": {"encoding": "utf-8"},
        },
    )
    script_path = tmp_path / "safe_reproduction.py"
    output_path = tmp_path / "safe_output.csv"
    script_path.write_text(script, encoding="utf-8")
    subprocess.run(
        [sys.executable, str(script_path), str(source), str(output_path)],
        check=True,
        cwd=tmp_path,
        capture_output=True,
        text=True,
    )
    result = pd.read_csv(output_path)
    assert result.columns.tolist() == [hostile, "label"]
    assert result[hostile].tolist() == [1, 2]
