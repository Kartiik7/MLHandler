from app.utils import file_utils


def test_default_upload_directory_uses_configured_temp_dir(monkeypatch, tmp_path):
    configured_path = tmp_path / "configured-uploads"
    monkeypatch.setattr(file_utils, "TEMP_DIR", str(configured_path))

    result = file_utils.ensure_uploads_dir()

    assert result == configured_path
    assert result.is_dir()
