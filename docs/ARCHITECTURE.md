# MLHandler architecture

## Services and data flow

The React/TypeScript client uploads files to FastAPI. FastAPI validates the CSV and configuration, stores the original upload through the storage adapter, and publishes a Celery task to Redis. Celery workers process tasks independently and write output artifacts through that same storage interface. FastAPI serves reports, downloads, lineage, and generated reproduction scripts.

```mermaid
sequenceDiagram
    participant UI as React client
    participant API as FastAPI
    participant Redis
    participant Worker as Celery worker
    participant Storage as Local or S3 storage
    UI->>API: POST /upload with CSV and config
    API->>Storage: Save uploads/{uuid}.csv
    API->>Redis: Enqueue processing task
    API-->>UI: task_id and queued status
    UI->>API: Connect WS /ws/{task_id}
    Redis->>Worker: Deliver task
    Worker->>Storage: Materialize input file
    loop Pipeline stages
        Worker->>Redis: Update progress state
        Redis-->>API: Task state
        API-->>UI: Progress frame
    end
    Worker->>Storage: Save CSV, Parquet, report, and lineage
    API-->>UI: done frame
    UI->>API: GET /download, /lineage, or /reproduce
    API->>Storage: Read task artifacts
    API-->>UI: Artifact or JSON response
```

## Pipeline stages

Workers run the stages in this order:

1. **Loader** — reads CSV data using UTF-8 and Latin-1 fallback, repairs common mixed-encoding text, normalizes duplicate headers, and reports row/column metadata.
2. **Field mapper** — applies configured schema aliases and canonical field names. With no schema, it leaves source names unchanged.
3. **Semantic inferencer** — detects semantic classes such as datetime, currency, percentage, boolean, numeric, and categorical values. It reports per-column confidence and high-cardinality signals.
4. **Type fixer** — converts numeric-like, date-like, and unit-bearing strings, optionally using schema field patterns and unit rules.
5. **Cleaner** — trims strings, handles missing values, drops configured empty columns, removes duplicates, and applies per-column imputations.
6. **Validator** — checks shape, empty names/columns, schema types, required fields, and numeric bounds.
7. **Outlier detector** — optionally flags, clips, or removes IQR outliers.
8. **Profiler** — produces per-column statistics, categorical summaries, outlier counts, and a guarded numeric correlation matrix.

The reporter builds the final report after profiling. Lineage records the source columns and the actions that affect the output, including mappings, type conversions, imputation, outlier handling, scaling, encoding, and renames.

## Configuration

`POST /upload` accepts either a JSON `config` form field or a `pipeline_yaml` form field. Config keys and YAML steps are validated; unknown keys are rejected. See the accepted step keys in `app/services/pipeline_config.py` and the validated model in `app/core/config.py`.

Example JSON config:

```json
{
  "imputation": {
    "age": "median",
    "region": "mode",
    "amount": {"strategy": "constant", "value": 0},
    "unused_column": "drop"
  },
  "outlier_handling": "clip",
  "outlier_threshold": 1.5,
  "scaling": "standard",
  "encoding": {"region": "one-hot"}
}
```

Per-column imputation accepts `mean`, `median`, `mode`, `constant` with a `value`, and `drop`. Outlier handling accepts `none`, `flag`, `clip`, and `remove`; scaling accepts `none`, `min-max`, and `standard`. Categorical encoding accepts `none`, `one-hot`, `ordinal`, or `frequency`, globally or by column. Legacy defaults such as `fill_missing_numeric`, `fill_missing_categorical`, `drop_duplicates`, `trim_strings`, `drop_empty_columns`, and `convert_types` remain supported.

YAML uses a strict `pipeline.steps` structure, for example:

```yaml
pipeline:
  name: default
  steps:
    - step: impute
      strategy: median
      apply_to: numeric
    - step: remove_outliers
      method: iqr
      strategy: clip
      threshold: 1.5
    - step: scale
      strategy: standard
    - step: encode
      strategy: one-hot
      column: region
```

Available YAML steps are `impute`, `deduplicate`, `trim_whitespace`, `remove_outliers`, `scale`, `encode`, `type_inference`, and `drop_empty_columns`. YAML is parsed with `yaml.safe_load`.

## Lineage and reproducibility

Each task writes `{task_id}_lineage.json` alongside its report. Events contain an action, reason, timestamp, affected count, optional column, and structured details needed to replay the transformation. `GET /lineage/{task_id}` returns the recorded events.

`GET /reproduce/{task_id}` reads the saved lineage and report and returns a standalone Python script using pandas and NumPy. The script embeds lineage/config values as JSON data, takes the source CSV and output CSV as positional arguments, and applies recorded transforms in order. For example:

```bash
python reproduce.py original.csv reproduced.csv
```

The generated script is validated by an end-to-end test that executes it against the original CSV and compares its DataFrame with the pipeline output.

## Runtime boundaries

- Celery retries transient I/O errors with exponential backoff and applies soft and hard time limits.
- WebSocket clients receive terminal failure frames; `/status/{task_id}` supports recovery when a socket drops.
- A Celery beat task deletes storage objects past `DOWNLOADS_TTL_SECONDS` every `CLEANUP_INTERVAL_SECONDS`.
- API-key enforcement, allowed CORS origins, paths, Redis TLS verification, and upload limits are configured through environment variables.
- The default in-memory API rate limiter is local to each API process. Use a shared Redis-backed limit when deploying multiple API instances.
