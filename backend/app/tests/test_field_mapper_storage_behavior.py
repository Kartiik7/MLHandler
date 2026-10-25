import pytest
import pandas as pd

from app.services.field_mapper import FieldMapper
from app.services.storage import LocalStorage


def test_field_mapper_maps_aliases_and_reports_missing_schema_fields():
    mapper = FieldMapper({"fields": {
        "Customer ID": {"aliases": ["cust_id"]},
        "Age": {"aliases": ["years"]},
    }})
    incoming = pd.DataFrame({"cust_id": [7], "unexpected": ["x"]})

    report = mapper.get_mapping_report(incoming)
    mapped = mapper.map_fields(incoming)

    assert report["total_columns"] == 2
    assert report["mappings"]["cust_id"] == {"mapped_to": "Customer ID", "match_type": "alias"}
    assert report["unmapped"] == ["unexpected"]
    assert list(mapped.columns) == ["Customer ID", "unexpected"]
    assert mapped["Customer ID"].tolist() == [7]


def test_field_mapper_handles_duplicate_headers_without_losing_data():
    mapper = FieldMapper({"fields": {"value": {"aliases": ["raw"]}}})
    incoming = pd.DataFrame([[1, 2]], columns=["raw", "raw"])

    mapped = mapper.map_fields(incoming)
    report = mapper.get_mapping_report(incoming)

    assert list(mapped.columns) == ["value", "value"]
    assert mapped.iloc[0].tolist() == [1, 2]
    assert report["mappings"]["raw"]["mapped_to"] == "value"
    assert report["total_columns"] == 2


def test_local_storage_round_trip_list_delete_and_missing_file(tmp_path):
    storage = LocalStorage(str(tmp_path))
    assert storage.put_bytes("nested/sample.csv", b"a,b\n1,2\n") == "nested/sample.csv"
    assert storage.exists("nested/sample.csv")
    assert storage.get_bytes("nested/sample.csv") == b"a,b\n1,2\n"
    assert list(storage.list_keys("nested/")) == ["nested/sample.csv"]

    storage.delete("nested/sample.csv")
    storage.delete("nested/sample.csv")
    assert not storage.exists("nested/sample.csv")
    with pytest.raises(FileNotFoundError):
        storage.get_bytes("nested/missing.csv")


@pytest.mark.parametrize("key", ["../outside.txt", "nested/../../outside.txt", ".."]) 
def test_local_storage_rejects_path_traversal(tmp_path, key):
    storage = LocalStorage(str(tmp_path / "root"))
    with pytest.raises(ValueError, match="escapes storage root"):
        storage.put_bytes(key, b"hostile")
