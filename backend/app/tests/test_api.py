import json

from fastapi.testclient import TestClient

from app.main import app
from app.api import routes
from app.services.storage import LocalStorage


def test_upload_rejects_non_csv():
    with TestClient(app) as client:
        response = client.post(
            "/upload",
            files={"file": ("data.txt", b"a,b\n1,2", "text/plain")},
        )
    assert response.status_code == 400
    assert "CSV" in response.json()["detail"]


def test_upload_queues_task(monkeypatch, tmp_path):
    storage = LocalStorage(str(tmp_path))
    monkeypatch.setattr(routes, "storage", storage)
    monkeypatch.setattr(routes, "storage_path", lambda key: str(storage._path(key)))

    class FakeTask:
        id = "task-upload-1"

    def fake_delay(*args):
        assert args[0].startswith("uploads/")
        return FakeTask()

    from app.tasks import process_csv_task
    monkeypatch.setattr(process_csv_task, "delay", fake_delay)

    with TestClient(app) as client:
        response = client.post(
            "/upload",
            files={"file": ("data.csv", b"a,b\n1,2", "text/csv")},
        )
    assert response.status_code == 200
    assert response.json() == {"task_id": "task-upload-1", "status": "queued"}


def test_download_and_column_stats(monkeypatch, tmp_path):
    storage = LocalStorage(str(tmp_path))
    monkeypatch.setattr(routes, "storage", storage)
    monkeypatch.setattr(routes, "storage_path", lambda key: str(storage._path(key)))
    storage.put_bytes("task-1.csv", b"a,b\n1,x\n2,y\n")
    storage.put_bytes(
        "task-1_report.json",
        json.dumps({"semantic_types": {"a": "numeric"}}).encode(),
    )

    with TestClient(app) as client:
        download = client.get("/download/task-1")
        stats = client.get("/column-stats/task-1")

    assert download.status_code == 200
    assert download.content.startswith(b"a,b")
    assert stats.status_code == 200
    assert stats.json()["total_rows"] == 2
    assert stats.json()["semantic_types"]["a"] == "numeric"


def test_download_missing_file_returns_404(monkeypatch, tmp_path):
    monkeypatch.setattr(routes, "storage", LocalStorage(str(tmp_path)))
    monkeypatch.setattr(routes, "storage_path", lambda key: str(routes.storage._path(key)))
    with TestClient(app) as client:
        response = client.get("/download/missing")
    assert response.status_code == 404


def test_quality_score_includes_dimension_breakdown_without_removing_legacy_keys(monkeypatch, tmp_path):
    storage = LocalStorage(str(tmp_path))
    monkeypatch.setattr(routes, "storage", storage)
    monkeypatch.setattr(routes, "storage_path", lambda key: str(storage._path(key)))
    storage.put_bytes("quality.csv", b"value\n1\n2\n")
    storage.put_bytes("quality_report.json", json.dumps({
        "rows_before": 2, "rows_after": 2, "columns_before": 1, "duplicates_removed": 0,
        "columns_dropped": [], "_raw_clean_stats": {"missing_before": {"value": 0}},
        "profile": {"columns": {"value": {"is_numeric": True, "outlier_count": 0}}},
    }).encode())
    with TestClient(app) as client:
        result = client.get("/quality-score/quality").json()
    assert "quality_score" in result and "missing_score" in result
    assert set(result["dimensions"]) == {"completeness", "uniqueness", "validity", "consistency"}
    assert result["dimensions"]["completeness"]["score"] == 100


def test_compare_includes_schema_drift(monkeypatch, tmp_path):
    storage = LocalStorage(str(tmp_path))
    monkeypatch.setattr(routes, "storage", storage)
    monkeypatch.setattr(routes, "storage_path", lambda key: str(storage._path(key)))
    for task_id, csv_data in (("a", b"x\ny\n1\na\n"), ("b", b"x,z\n1,2\na,3\n")):
        storage.put_bytes(f"{task_id}.csv", csv_data)
        storage.put_bytes(f"{task_id}_report.json", json.dumps({"load_metadata": {}, "profile": {"columns": {}}}).encode())
    with TestClient(app) as client:
        result = client.get("/compare/a/b").json()
    assert result["schema_drift"]["added_columns"] == ["z"]
    assert result["schema_drift"]["changed"] is True


def test_websocket_progress_flow(monkeypatch):
    updates = iter(
        [
            {"state": "PENDING", "info": None, "result": None},
            {"state": "PROGRESS", "info": {"percent": 50, "stage": "Cleaning"}, "result": None},
            {"state": "SUCCESS", "info": None, "result": {"report": {"ok": True}}},
        ]
    )
    monkeypatch.setattr(routes, "_get_task_info", lambda task_id: next(updates))

    with TestClient(app) as client:
        with client.websocket_connect("/ws/task-1") as websocket:
            assert websocket.receive_json()["status"] == "pending"
            assert websocket.receive_json()["percent"] == 50
            assert websocket.receive_json()["status"] == "done"
