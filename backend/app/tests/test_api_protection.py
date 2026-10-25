import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient

from app.api import routes
from app.main import app
from app.services.storage import LocalStorage


def test_api_key_is_checked_on_routes_when_enabled(monkeypatch, tmp_path):
    storage = LocalStorage(str(tmp_path))
    monkeypatch.setattr(routes, "storage", storage)
    monkeypatch.setattr(routes, "storage_path", lambda key: str(storage._path(key)))
    monkeypatch.setattr(routes, "REQUIRE_API_KEY", True)
    monkeypatch.setattr(routes, "API_KEY", "secret-key")
    task_id = "88888888-8888-4888-8888-888888888888"

    with TestClient(app) as client:
        assert client.get(f"/download/{task_id}").status_code == 401
        assert client.get(f"/download/{task_id}", headers={"X-API-Key": "wrong"}).status_code == 401
        authorized = client.get(f"/download/{task_id}", headers={"X-API-Key": "secret-key"})
    assert authorized.status_code == 404


def test_upload_rate_limit_applies_per_client_window(monkeypatch):
    routes._upload_attempts.clear()
    monkeypatch.setattr(routes, "RATE_LIMIT_REQUESTS", 1)
    monkeypatch.setattr(routes, "RATE_LIMIT_WINDOW_SECONDS", 60)
    routes._authorize_upload("test-client")
    with pytest.raises(HTTPException) as exc:
        routes._authorize_upload("test-client")
    assert exc.value.status_code == 429


def test_cors_uses_configured_origin_allowlist():
    with TestClient(app) as client:
        allowed = client.get("/health", headers={"Origin": "http://localhost:3000"})
        denied = client.get("/health", headers={"Origin": "https://attacker.example"})
    assert allowed.headers.get("access-control-allow-origin") == "http://localhost:3000"
    assert "access-control-allow-origin" not in denied.headers
