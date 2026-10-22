# MLHandler architecture

## Components

The browser talks to FastAPI for uploads, progress, analysis, and downloads.
FastAPI publishes Celery jobs to Redis. Workers run the pipeline and use the
storage interface for all durable inputs and outputs. The default adapter is
local storage; S3-compatible storage is selected with `STORAGE_BACKEND=s3`.

```mermaid
sequenceDiagram
    participant UI as React UI
    participant API as FastAPI
    participant R as Redis
    participant W as Celery worker
    participant S as Storage
    UI->>API: POST /upload (CSV + config)
    API->>S: put uploads/{uuid}.csv
    API->>R: enqueue task
    API-->>UI: task_id
    UI->>API: WebSocket /ws/{task_id}
    R->>W: deliver task
    W->>S: download input to task temp file
    W-->>R: progress state per stage
    R-->>API: task state
    API-->>UI: progress or failure
    W->>S: put outputs and report
    UI->>API: GET /status or /download
```

## Reliability boundaries

- Celery retries transient storage and I/O errors with exponential backoff.
- Soft and hard task time limits prevent permanently stuck jobs.
- WebSocket clients can recover through `/status/{task_id}`.
- Redis AOF protects local restarts, but it is not a substitute for a
  production HA Redis topology.