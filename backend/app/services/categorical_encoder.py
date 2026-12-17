"""Deterministic categorical encoding with serializable fitted mappings."""
from typing import Any, Tuple

import pandas as pd


def encode_categoricals(df: pd.DataFrame, config: Any = "none") -> Tuple[pd.DataFrame, list[dict]]:
    """Encode selected categorical columns and return exact transformation records."""
    result = df.copy()
    categorical = [c for c in result.columns if
                   pd.api.types.is_object_dtype(result[c]) or
                   pd.api.types.is_string_dtype(result[c]) or
                   isinstance(result[c].dtype, pd.CategoricalDtype)]
    if isinstance(config, str):
        strategy_by_column = {c: config.lower() for c in categorical}
    elif isinstance(config, dict):
        strategy_by_column = {}
        for col, spec in config.items():
            if col not in result.columns:
                continue
            if isinstance(spec, dict):
                strategy_by_column[col] = spec.get("strategy", "none").lower()
            else:
                strategy_by_column[col] = str(spec).lower()
    else:
        raise ValueError("encoding must be a strategy string or column mapping")

    records = []
    for col, strategy in strategy_by_column.items():
        if strategy == "none":
            continue
        if col not in categorical:
            raise ValueError(f"Cannot encode non-categorical column '{col}'")
        values = result[col]
        categories = sorted(values.dropna().unique().tolist(), key=lambda value: str(value))
        record: dict[str, Any]
        if strategy == "one-hot":
            dummies = pd.get_dummies(values, prefix=str(col), prefix_sep="__", dtype="int64", dummy_na=False)
            output_columns = [str(name) for name in dummies.columns]
            result = result.drop(columns=[col]).join(dummies)
            record = {"column": str(col), "strategy": strategy, "categories": categories,
                      "output_columns": output_columns}
        elif strategy == "ordinal":
            if isinstance(config, dict) and isinstance(config.get(col), dict) and config[col].get("categories"):
                categories = list(config[col]["categories"])
            mapping = {value: index for index, value in enumerate(categories)}
            result[col] = values.map(mapping).astype("Int64")
            record = {"column": str(col), "strategy": strategy, "categories": categories, "mapping": mapping}
        elif strategy == "frequency":
            frequencies = values.value_counts(normalize=True, dropna=True).to_dict()
            result[col] = values.map(frequencies)
            record = {"column": str(col), "strategy": strategy, "frequencies": frequencies}
        else:
            raise ValueError(f"Unsupported encoding strategy for '{col}': {strategy}")
        records.append(record)
    return result, records
