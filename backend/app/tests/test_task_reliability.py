import uuid

from fastapi.testclient import TestClient

from app.api import routes
from app.celery_app import celery_app
from app.core.config import TASK_MAX_RETRIES, TASK_SOFT_TIME_LIMIT_SECONDS, TASK_TIME_LIMIT_SECONDS
from app.main import app
from app.tasks import process_csv_task


def test_celery_task_uses_transient_retry_backoff_and_time_limits():
    assert set(process_csv_task.autoretry_for) == {OSError, TimeoutError, ConnectionError}
    assert process_csv_task.retry_backoff is True
    assert process_csv_task.retry_jitter is True
    assert process_csv_task.max_retries == TASK_MAX_RETRIES
    assert celery_app.conf.task_time_limit == TASK_TIME_LIMIT_SECONDS
    assert celery_app.conf.task_soft_time_limit == TASK_SOFT_TIME_LIMIT_SECONDS


def test_non_transient_task_failure_is_marked_failure(monkeypatch, tmp_path):
    import app.tasks as task_module

    class BrokenStorage:
        def download_to_path(self, key, path):
            raise ValueError("invalid input")

        def delete(self, key):
            pass

    monkeypatch.setattr(task_module, "storage", BrokenStorage())
    monkeypatch.setattr(task_module, "temporary_path", lambda suffix="": str(tmp_path / f"input{suffix}"))
    result = process_csv_task.apply(
        args=["uploads/bad.csv", "bad.csv", {}],
        task_id=str(uuid.uuid4()),
    )
    assert result.state == "FAILURE"


def test_websocket_sends_terminal_error_if_result_backend_poll_fails(monkeypatch):
    def broken_poll(task_id):
        raise ConnectionError("backend unavailable")

    monkeypatch.setattr(routes, "_get_task_info", broken_poll)
    with TestClient(app) as client:
        with client.websocket_connect(f"/ws/{uuid.uuid4()}") as websocket:
            message = websocket.receive_json()
    assert message["status"] == "error"
    assert message["stage"] == "Failed"
    assert "unavailable" in message["error"]
