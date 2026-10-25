import json

import pytest

from app.services.lineage import LineageTracker
from app.services.pipeline_config import parse_pipeline_yaml, pipeline_steps_to_config


def test_lineage_records_transformations_in_order_with_fields():
    tracker = LineageTracker()
    tracker.log("loaded", "upload", 3, details={"rows": 3})
    tracker.log("imputed", "median", 1, column="age", details={"strategy": "median"})
    tracker.log("scaled", "standard", 3, details={"strategy": "standard"})

    payload = tracker.to_dict()
    assert payload["total_events"] == 3
    assert [event["action"] for event in payload["events"]] == ["loaded", "imputed", "scaled"]
    assert payload["events"][1]["column"] == "age"
    assert payload["events"][1]["affected_count"] == 1
    assert payload["events"][1]["details"] == {"strategy": "median"}
    assert all(event["timestamp"] for event in payload["events"])
    assert json.loads(tracker.to_json()) == payload


def test_empty_lineage_is_a_minimal_valid_payload():
    assert LineageTracker().to_dict() == {"total_events": 0, "events": []}


def test_pipeline_yaml_preserves_step_order_and_translates_options():
    steps = parse_pipeline_yaml("""pipeline:
  steps:
    - step: impute
      column: age
      strategy: median
    - step: remove_outliers
      strategy: clip
      method: iqr
      threshold: 2
    - step: scale
      strategy: standard
""")
    assert [step["step"] for step in steps] == ["impute", "remove_outliers", "scale"]
    assert pipeline_steps_to_config(steps) == {
        "imputation": {"age": "median"},
        "outlier_handling": "clip",
        "outlier_method": "iqr",
        "outlier_threshold": 2,
        "scaling": "standard",
    }


def test_failed_pipeline_stage_returns_failure_with_stage_message(monkeypatch, tmp_path):
    import uuid
    import app.tasks as task_module
    from app.tasks import process_csv_task

    class InputStorage:
        def download_to_path(self, key, path):
            with open(path, "wb") as upload:
                upload.write(b"value\n1\n")

        def delete(self, key):
            pass

    monkeypatch.setattr(task_module, "storage", InputStorage())
    monkeypatch.setattr(task_module, "temporary_path", lambda suffix="": str(tmp_path / f"input{suffix}"))
    monkeypatch.setattr(task_module, "TEMP_DIR", str(tmp_path))
    import app.services.cleaner as cleaner
    monkeypatch.setattr(cleaner, "clean_dataframe", lambda *args, **kwargs: (_ for _ in ()).throw(ValueError("cleaning stage rejected input")))

    result = process_csv_task.apply(args=["upload.csv", "upload.csv", {}], task_id=str(uuid.uuid4()))
    assert result.state == "FAILURE"
    assert isinstance(result.info, ValueError)
    assert str(result.info) == "cleaning stage rejected input"


def test_pipeline_emits_increasing_progress_for_each_stage(monkeypatch, tmp_path):
    import uuid
    import app.tasks as task_module
    from app.services.storage import LocalStorage
    from app.tasks import process_csv_task

    source = tmp_path / "input.csv"
    source.write_text("value\n1\n2\n3\n", encoding="utf-8")
    test_storage = LocalStorage(str(tmp_path / "storage"))
    test_storage.put_bytes("uploads/input.csv", source.read_bytes())
    output_dir = tmp_path / "artifacts"
    output_dir.mkdir()
    updates = []
    monkeypatch.setattr(task_module, "storage", test_storage)
    monkeypatch.setattr(task_module, "TEMP_DIR", str(output_dir))
    monkeypatch.setattr(task_module, "temporary_path", lambda suffix="": str(tmp_path / f"local-input{suffix}"))
    monkeypatch.setattr(task_module, "_update", lambda percent, stage: updates.append((percent, stage)))

    result = process_csv_task.apply(
        args=["uploads/input.csv", "input.csv", {}], task_id=str(uuid.uuid4())
    )

    assert result.successful(), result.result
    assert updates == [
        (5, "Loading CSV"),
        (20, "Mapping fields"),
        (40, "Inferring and fixing column types"),
        (55, "Cleaning data"),
        (70, "Validating dataset"),
        (80, "Generating profiling report"),
        (90, "Building report"),
        (95, "Saving outputs"),
    ]


@pytest.mark.parametrize(
    "yaml_text, message",
    [
        ("pipeline:\n  steps: []\n  extra: true\n", "Unknown pipeline keys"),
        ("pipeline:\n  steps:\n    - step: scale\n      strategy: impossible\n", "Invalid strategy"),
        ("pipeline:\n  steps:\n    - step: remove_outliers\n      strategy: explode\n", "Invalid strategy"),
    ],
)
def test_pipeline_yaml_rejects_invalid_configuration_values(yaml_text, message):
    with pytest.raises(ValueError, match=message):
        parse_pipeline_yaml(yaml_text)
