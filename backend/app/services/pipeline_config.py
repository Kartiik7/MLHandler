from typing import Any, Dict, List, cast

import yaml


DEFAULT_STEP_CONFIGS = {
    "impute": {"strategy": "median", "apply_to": "numeric"},
    "deduplicate": {"subset": "all"},
    "trim_whitespace": {"apply_to": "all"},
    "remove_outliers": {"method": "iqr", "threshold": 1.5, "strategy": "remove"},
    "scale": {"strategy": "none"},
    "encode": {"strategy": "none"},
    "type_inference": {"enabled": True},
    "drop_empty_columns": {"threshold": 0.9},
}

PIPELINE_KEYS = {"name", "version", "steps"}
STEP_KEYS = {
    "impute": {"step", "strategy", "apply_to", "column", "value"},
    "deduplicate": {"step", "subset"},
    "trim_whitespace": {"step", "apply_to"},
    "remove_outliers": {"step", "method", "threshold", "strategy"},
    "scale": {"step", "strategy"},
    "type_inference": {"step", "enabled"},
    "drop_empty_columns": {"step", "threshold"},
    "encode": {"step", "strategy", "column", "columns"},
}


def parse_pipeline_yaml(yaml_string: str) -> List[Dict[str, Any]]:
    """Parse YAML pipeline config and fill defaults per step."""
    try:
        config = yaml.safe_load(yaml_string)
    except yaml.YAMLError as exc:
        raise ValueError(f"Invalid YAML: {exc}")

    if not isinstance(config, dict):
        raise ValueError("YAML must define an object with a 'pipeline.steps' key")

    if set(config) != {"pipeline"} or not isinstance(config["pipeline"], dict):
        raise ValueError("YAML must contain only a 'pipeline' object")
    if set(config["pipeline"]) - PIPELINE_KEYS:
        raise ValueError(f"Unknown pipeline keys: {sorted(set(config['pipeline']) - PIPELINE_KEYS)}")
    if "steps" not in config["pipeline"]:
        raise ValueError("YAML must contain a 'pipeline.steps' key")

    raw_steps = config["pipeline"]["steps"]
    if not isinstance(raw_steps, list):
        raise ValueError("pipeline.steps must be a list")

    steps: List[Dict[str, Any]] = []
    for raw_step in raw_steps:
        if not isinstance(raw_step, dict) or "step" not in raw_step:
            raise ValueError(f"Each step must have a 'step' key: {raw_step}")
        step_config = cast(Dict[str, Any], raw_step)
        step_name = step_config["step"]
        if step_name not in DEFAULT_STEP_CONFIGS:
            raise ValueError(f"Unknown step: {step_name}")
        unknown_keys = set(step_config) - STEP_KEYS[step_name]
        if unknown_keys:
            raise ValueError(f"Unknown keys for step '{step_name}': {sorted(unknown_keys)}")
        strategy = step_config.get("strategy")
        allowed_strategies = {
            "impute": {"mean", "median", "mode", "constant", "drop"},
            "remove_outliers": {"flag", "clip", "remove"},
            "scale": {"none", "min-max", "standard"},
            "encode": {"none", "one-hot", "ordinal", "frequency"},
        }
        if step_name in allowed_strategies and strategy is not None and strategy not in allowed_strategies[step_name]:
            raise ValueError(f"Invalid strategy '{strategy}' for step '{step_name}'")
        defaults = cast(Dict[str, Any], DEFAULT_STEP_CONFIGS[step_name])
        merged = {**defaults, **step_config}
        steps.append(merged)

    return steps


def pipeline_steps_to_config(steps: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Convert parsed pipeline steps to existing cleaning config format."""
    config: Dict[str, Any] = {}
    for step in steps:
        name = step["step"]
        if name == "impute":
            if step.get("column"):
                strategy = step["strategy"]
                if strategy == "constant":
                    if "value" not in step:
                        raise ValueError(f"impute column '{step['column']}' with constant strategy requires a value")
                    strategy = {"strategy": "constant", "value": step["value"]}
                config.setdefault("imputation", {})[step["column"]] = strategy
            else:
                if step["strategy"] == "constant":
                    raise ValueError("constant imputation in YAML requires a column and value")
                target = step.get("apply_to", "numeric")
                config["fill_missing_numeric" if target == "numeric" else "fill_missing_categorical"] = step["strategy"]
        elif name == "remove_outliers":
            config["outlier_handling"] = step.get("strategy", "remove")
            config["outlier_method"] = step["method"]
            config["outlier_threshold"] = step["threshold"]
        elif name == "deduplicate":
            config["drop_duplicates"] = True
        elif name == "drop_empty_columns":
            config["empty_col_threshold"] = step["threshold"]
        elif name == "type_inference":
            config["fix_types"] = step["enabled"]
        elif name == "scale":
            config["scaling"] = step["strategy"]
        elif name == "encode":
            config["encoding"] = step.get("columns") or step.get("column") or step["strategy"]
    return config
