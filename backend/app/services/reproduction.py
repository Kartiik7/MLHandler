"""Build standalone pandas scripts from persisted pipeline lineage."""
import json
from typing import Any, Dict


def build_reproduction_script(lineage: Dict[str, Any], report: Dict[str, Any]) -> str:
    """Return a Python script that replays the recorded tabular transformations."""
    events = lineage.get("events", [])
    config = report.get("config_used", {}) or {}
    type_info = next((event.get("details", {}) for event in events if event.get("action") == "types_converted"), {})
    clean_info = next((event.get("details", {}) for event in events if event.get("action") == "nulls_imputed"), {})
    conversions = type_info.get("conversions", {}) or {}
    dropped = clean_info.get("dropped_columns", []) or []
    rename_pairs = []
    field_mappings = []
    for event in events:
        if event.get("action") == "columns_renamed":
            rename_pairs.extend((item["from"], item["to"]) for item in event.get("details", [])
                                if item.get("from") and item.get("to"))
        if event.get("action") == "fields_mapped":
            field_mappings.extend((item.get("source"), item.get("target")) for item in event.get("details", [])
                                  if item.get("source") and item.get("target"))
    constants = {
        "CONFIG": config, "TYPE_CONVERSIONS": conversions,
        "DROPPED_COLUMNS": dropped, "RENAME_PAIRS": rename_pairs,
        "FIELD_MAPPINGS": field_mappings, "EVENTS": events,
    }
    lines = [
        '"""Reproduce an MLHandler transformation run from its lineage record."""',
        "import argparse, json",
        "import numpy as np",
        "import pandas as pd",
    ]
    for name, value in constants.items():
        lines.append(f"{name} = json.loads({json.dumps(json.dumps(value, ensure_ascii=False))})")
    lines += [
        "",
        "def transform(df):",
        "    df = df.copy()",
        "    for source, target in FIELD_MAPPINGS:",
        "        if source in df.columns: df = df.rename(columns={source: target})",
        "    if CONFIG.get('convert_types', True):",
        "        for col, info in TYPE_CONVERSIONS.items():",
        "            if col not in df.columns: continue",
        "            action = info.get('action')",
        "            if action == 'to_numeric': df[col] = pd.to_numeric(df[col].astype(str).str.replace(r'[, ]+', '', regex=True), errors='coerce')",
        "            elif action == 'to_datetime': df[col] = pd.to_datetime(df[col].astype(str), errors='coerce', format='mixed')",
        "            elif action == 'unit_extraction': df[col] = pd.to_numeric(df[col].astype(str).str.extract(r'([-+]?(?:\\d+(?:\\.\\d*)?|\\.\\d+))', expand=False), errors='coerce')",
        "    if CONFIG.get('trim_strings', True):",
        "        for col in df.select_dtypes(include=['object', 'string']).columns: df[col] = df[col].map(lambda x: x.strip() if isinstance(x, str) else x)",
        "    df = df.replace(r'^\\s*(?:NA|N/A|NULL|None|none)?\\s*$', np.nan, regex=True)",
        "    if CONFIG.get('drop_duplicates', True): df = df.drop_duplicates(keep='first')",
        "    for col in DROPPED_COLUMNS:",
        "        if col in df.columns: df = df.drop(columns=[col])",
        "    for col, spec in (CONFIG.get('imputation', {}) or {}).items():",
        "        if col not in df.columns: continue",
        "        strategy = spec.get('strategy') if isinstance(spec, dict) else spec",
        "        value = spec.get('value') if isinstance(spec, dict) else CONFIG.get('imputation_constant')",
        "        if strategy == 'drop': df = df.drop(columns=[col])",
        "        elif strategy == 'constant': df[col] = df[col].fillna(value)",
        "        elif strategy == 'mean' and pd.api.types.is_numeric_dtype(df[col]): df[col] = df[col].fillna(df[col].mean())",
        "        elif strategy == 'median' and pd.api.types.is_numeric_dtype(df[col]): df[col] = df[col].fillna(df[col].median())",
        "        elif strategy == 'mode':",
        "            modes = df[col].mode(dropna=True)",
        "            if len(modes): df[col] = df[col].fillna(modes.iloc[0])",
        "    for col in list(df.columns):",
        "        if col in (CONFIG.get('imputation', {}) or {}) or pd.api.types.is_datetime64_any_dtype(df[col]): continue",
        "        strategy = CONFIG.get('fill_missing_numeric', 'median') if pd.api.types.is_numeric_dtype(df[col]) else CONFIG.get('fill_missing_categorical', 'mode')",
        "        modes = df[col].mode(dropna=True)",
        "        if strategy == 'mean' and pd.api.types.is_numeric_dtype(df[col]): df[col] = df[col].fillna(df[col].mean())",
        "        elif strategy == 'median' and pd.api.types.is_numeric_dtype(df[col]): df[col] = df[col].fillna(df[col].median())",
        "        elif strategy == 'mode' and len(modes): df[col] = df[col].fillna(modes.iloc[0])",
        "        elif strategy == 'unknown': df[col] = df[col].fillna('Unknown')",
        "        elif strategy == 'zero': df[col] = df[col].fillna(0)",
        "    outlier_event = next((e for e in EVENTS if str(e.get('action', '')).startswith('outliers_') and e.get('action') != 'outliers_none'), None)",
        "    if outlier_event:",
        "        strategy = outlier_event['details'].get('strategy', 'none')",
        "        reason = outlier_event.get('reason', '')",
        "        threshold = float(reason.rsplit(' ', 1)[-1]) if reason else float(CONFIG.get('outlier_threshold', 1.5))",
        "        masks, bounds = {}, {}",
        "        for col in df.select_dtypes(include=['number']).columns:",
        "            q1, q3 = df[col].quantile([0.25, 0.75]); spread = q3 - q1",
        "            bounds[col] = (q1 - threshold * spread, q3 + threshold * spread)",
        "            masks[col] = (df[col] < bounds[col][0]) | (df[col] > bounds[col][1])",
        "        if strategy == 'clip':",
        "            for col, (low, high) in bounds.items(): df[col] = df[col].clip(low, high)",
        "        elif strategy == 'remove' and masks: df = df.loc[~pd.DataFrame(masks, index=df.index).any(axis=1)].reset_index(drop=True)",
        "        elif strategy == 'flag':",
        "            for col, mask in masks.items(): df[f'{col}_outlier'] = mask",
        "    scale_event = next((e for e in EVENTS if e.get('action') == 'scaled'), None)",
        "    if scale_event:",
        "        strategy = scale_event['details'].get('strategy')",
        "        for col in scale_event['details'].get('columns', []):",
        "            if col not in df.columns: continue",
        "            if strategy == 'min-max':",
        "                low, high = df[col].min(), df[col].max(); df[col] = (df[col] - low) / (high - low) if high != low else 0.0",
        "            elif strategy == 'standard':",
        "                std = df[col].std(ddof=0); df[col] = (df[col] - df[col].mean()) / std if std else 0.0",
        "    for event in EVENTS:",
        "        if event.get('action') != 'encoded': continue",
        "        spec = event.get('details', {}); col = spec.get('column'); strategy = spec.get('strategy')",
        "        if col not in df.columns: continue",
        "        if strategy == 'one-hot': df = df.drop(columns=[col]).join(pd.get_dummies(df[col], prefix=col, prefix_sep='__', dtype='int64', dummy_na=False))",
        "        elif strategy == 'ordinal': df[col] = df[col].map(spec.get('mapping') or {str(v): i for i, v in enumerate(spec.get('categories', []))}).astype('Int64')",
        "        elif strategy == 'frequency': df[col] = df[col].map(spec.get('frequencies', {}))",
        "    for source, target in RENAME_PAIRS:",
        "        if source in df.columns: df = df.rename(columns={source: target})",
        "    return df",
        "",
        "if __name__ == '__main__':",
        "    parser = argparse.ArgumentParser()",
        "    parser.add_argument('input_csv')",
        "    parser.add_argument('output_csv', nargs='?', default='reproduced.csv')",
        "    args = parser.parse_args()",
        "    transform(pd.read_csv(args.input_csv)).to_csv(args.output_csv, index=False)",
    ]
    return "\n".join(lines) + "\n"
