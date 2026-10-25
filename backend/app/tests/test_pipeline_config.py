from app.services.pipeline_config import parse_pipeline_yaml, pipeline_steps_to_config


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
