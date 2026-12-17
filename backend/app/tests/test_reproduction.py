
from app.services.reproduction import build_reproduction_script


def test_reproduction_script_embeds_lineage_and_compiles():
    lineage = {"events": [
        {"action": "types_converted", "details": {"conversions": {"amount": {"action": "to_numeric"}}}},
        {"action": "outliers_clip", "reason": "IQR threshold 2.0", "details": {"strategy": "clip"}},
        {"action": "scaled", "details": {"strategy": "standard", "columns": ["amount"]}},
        {"action": "encoded", "details": {"column": "kind", "strategy": "ordinal", "categories": ["a", "b"], "mapping": {"a": 0, "b": 1}}},
    ]}
    report = {"config_used": {"fill_missing_numeric": "mean", "imputation": {"kind": "mode"}}}
    script = build_reproduction_script(lineage, report)
    compile(script, "reproduce.py", "exec")
    assert "TYPE_CONVERSIONS" in script
    assert "pd.read_csv(args.input_csv, **read_options)" in script
    assert "outlier_event" in script
