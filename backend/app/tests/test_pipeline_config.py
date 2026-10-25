from app.services.pipeline_config import parse_pipeline_yaml, pipeline_steps_to_config
import pytest


def test_yaml_exposes_per_column_constant_imputation_encoding_and_scaling():
    steps = parse_pipeline_yaml("""
pipeline:
  steps:
    - step: impute
      column: score
      strategy: constant
      value: 0
    - step: encode
      columns:
        plan: ordinal
    - step: scale
      strategy: min-max
""")
    config = pipeline_steps_to_config(steps)
    assert config["imputation"]["score"] == {"strategy": "constant", "value": 0}
    assert config["encoding"] == {"plan": "ordinal"}
    assert config["scaling"] == "min-max"


@pytest.mark.parametrize("yaml_text", [
    "pipeline:\n  name: valid\n  unexpected: true\n  steps: []\n",
    "pipeline:\n  steps:\n    - step: scale\n      strategy: standard\n      unexpected: true\n",
])
def test_yaml_rejects_unknown_keys(yaml_text):
    with pytest.raises(ValueError, match="Unknown"):
        parse_pipeline_yaml(yaml_text)
