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
    task_id = "11111111-1111-4111-8111-111111111111"
    storage.put_bytes(f"{task_id}.csv", b"a,b\n1,x\n2,y\n")
    storage.put_bytes(
        f"{task_id}_report.json",
        json.dumps({"semantic_types": {"a": "numeric"}}).encode(),
    )

    with TestClient(app) as client:
        download = client.get(f"/download/{task_id}")
        stats = client.get(f"/column-stats/{task_id}")

    assert download.status_code == 200
    assert download.content.startswith(b"a,b")
    assert stats.status_code == 200
    assert stats.json()["total_rows"] == 2
    assert stats.json()["semantic_types"]["a"] == "numeric"


def test_download_missing_file_returns_404(monkeypatch, tmp_path):
    monkeypatch.setattr(routes, "storage", LocalStorage(str(tmp_path)))
    monkeypatch.setattr(routes, "storage_path", lambda key: str(routes.storage._path(key)))
    with TestClient(app) as client:
        response = client.get("/download/22222222-2222-4222-8222-222222222222")
    assert response.status_code == 404
    assert response.json()["error"] == response.json()["detail"]


def test_http_and_validation_errors_have_consistent_additive_shape():
    with TestClient(app) as client:
        missing = client.get("/download/not-a-uuid")
        invalid = client.post("/upload", data={})
    assert missing.status_code == 400
    assert set(("error", "detail")).issubset(missing.json())
    assert invalid.status_code == 422
    assert invalid.json()["error"] == "Request validation failed"
    assert isinstance(invalid.json()["detail"], list)


def test_quality_score_includes_dimension_breakdown_without_removing_legacy_keys(monkeypatch, tmp_path):
    storage = LocalStorage(str(tmp_path))
    monkeypatch.setattr(routes, "storage", storage)
    monkeypatch.setattr(routes, "storage_path", lambda key: str(storage._path(key)))
    task_id = "33333333-3333-4333-8333-333333333333"
    storage.put_bytes(f"{task_id}.csv", b"value\n1\n2\n")
    storage.put_bytes(f"{task_id}_report.json", json.dumps({
        "rows_before": 2, "rows_after": 2, "columns_before": 1, "duplicates_removed": 0,
        "columns_dropped": [], "_raw_clean_stats": {"missing_before": {"value": 0}},
        "profile": {"columns": {"value": {"is_numeric": True, "outlier_count": 0}}},
    }).encode())
    with TestClient(app) as client:
        result = client.get(f"/quality-score/{task_id}").json()
    assert "quality_score" in result and "missing_score" in result
    assert set(result["dimensions"]) == {"completeness", "uniqueness", "validity", "consistency"}
    assert result["dimensions"]["completeness"]["score"] == 100


def test_compare_includes_schema_drift(monkeypatch, tmp_path):
    storage = LocalStorage(str(tmp_path))
    monkeypatch.setattr(routes, "storage", storage)
    monkeypatch.setattr(routes, "storage_path", lambda key: str(storage._path(key)))
    task_a = "44444444-4444-4444-8444-444444444444"
    task_b = "55555555-5555-4555-8555-555555555555"
    for task_id, csv_data in ((task_a, b"x\ny\n1\na\n"), (task_b, b"x,z\n1,2\na,3\n")):
        storage.put_bytes(f"{task_id}.csv", csv_data)
        storage.put_bytes(f"{task_id}_report.json", json.dumps({"load_metadata": {}, "profile": {"columns": {}}}).encode())
    with TestClient(app) as client:
        result = client.get(f"/compare/{task_a}/{task_b}").json()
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
        with client.websocket_connect("/ws/66666666-6666-4666-8666-666666666666") as websocket:
            assert websocket.receive_json()["status"] == "pending"
            assert websocket.receive_json()["percent"] == 50
            assert websocket.receive_json()["status"] == "done"


def test_reproduce_returns_clear_404_when_artifacts_are_missing(monkeypatch, tmp_path):
    storage = LocalStorage(str(tmp_path))
    monkeypatch.setattr(routes, "storage", storage)
    monkeypatch.setattr(routes, "storage_path", lambda key: str(storage._path(key)))
    task_id = "88888888-8888-4888-8888-888888888888"

    with TestClient(app) as client:
        response = client.get(f"/reproduce/{task_id}")

    assert response.status_code == 404
    assert response.json()["error"] == "Lineage or report not found"


def test_websocket_sends_terminal_failure_for_failed_task(monkeypatch):
    monkeypatch.setattr(
        routes,
        "_get_task_info",
        lambda task_id: {"state": "FAILURE", "info": {"error": "invalid input"}, "result": None},
    )

    with TestClient(app) as client:
        with client.websocket_connect("/ws/99999999-9999-4999-8999-999999999999") as websocket:
            message = websocket.receive_json()

    assert message["status"] == "error"
    assert message["stage"] == "Failed"
    assert message["error"] == "invalid input"


def test_file_routes_reject_non_uuid_task_ids(monkeypatch, tmp_path):
    storage = LocalStorage(str(tmp_path))
    monkeypatch.setattr(routes, "storage", storage)
    monkeypatch.setattr(routes, "storage_path", lambda key: str(storage._path(key)))
    with TestClient(app) as client:
        for route in ("/download/nope", "/lineage/nope", "/reproduce/nope", "/quality-score/nope"):
            response = client.get(route)
            assert response.status_code == 400, route
        compare = client.get("/compare/nope/77777777-7777-4777-8777-777777777777")
        assert compare.status_code == 400
        body_task = client.post("/api/outliers", json={"task_id": "../../secret"})
        assert body_task.status_code == 400
