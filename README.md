# MLHandler

MLHandler is an asynchronous CSV preprocessing and exploratory-analysis service.
It turns an uploaded dataset into cleaned CSV, Parquet, Excel, profiling,
quality, and lineage artifacts while the browser receives live task progress.

## Problem statement

Data preparation is often a slow, repetitive, and opaque step between raw
exports and useful analysis. MLHandler provides a reproducible pipeline for
type fixing, missing-value handling, validation, outlier detection, profiling,
and report generation without blocking an HTTP request.

## Architecture

```mermaid
flowchart LR
    Browser[React frontend] -->|POST /upload| API[FastAPI API]
    Browser <-->|WebSocket /ws/task_id| API
    Browser -->|GET /status/task_id| API
    API -->|enqueue| Redis[(Redis broker/result backend)]
    Redis --> Worker[Celery workers]
    Worker --> Services[8-stage pandas service pipeline]
    Worker --> Storage[(LocalStorage or S3/MinIO)]
    API --> Storage
    Flower[Flower] --> Redis
```

## Request flow

1. The browser validates the CSV name and size and posts multipart data to
   `POST /upload`.
2. FastAPI stores the upload through the configured storage adapter and returns
   `{ "task_id": "...", "status": "queued" }`.
3. Celery workers materialize only the current task's input locally, execute the
   eight pipeline stages, and write artifacts through the storage adapter.
4. The WebSocket emits queued, processing, success, and failure events.
   The frontend polls `GET /status/{task_id}` if the socket drops.
5. Reports and artifacts are available through the download and analysis APIs.

## Quick start

```bash
copy backend\.env.example backend\.env  # Windows
docker compose up --build
```

Services:

| Service | URL |
|---|---|
| Frontend | http://localhost:3000 |
| API and Swagger | http://localhost:8000/docs |
| Flower | http://localhost:5555 |
| MinIO console | http://localhost:9001 |

Local Compose defaults to `STORAGE_BACKEND=local`. To use MinIO, set
`STORAGE_BACKEND=s3` in the environment before starting the stack. See
[`backend/.env.example`](backend/.env.example) for all settings.

## API

| Method | Endpoint | Purpose |
|---|---|---|
| POST | `/upload` | Validate, store, and enqueue a CSV |
| GET | `/status/{task_id}` | Poll task state and resume after socket loss |
| WS | `/ws/{task_id}` | Stream task progress |
| GET | `/download/{task_id}` | Download CSV, Parquet, or Excel |
| GET | `/lineage/{task_id}` | Read transformation lineage |
| GET | `/column-stats/{task_id}` | Column statistics and semantic types |
| GET | `/datasets` | Completed task history |
| GET | `/histogram/{task_id}/{column}` | Numeric histogram |
| GET | `/correlation/{task_id}` | Pearson correlation matrix |
| GET | `/quality-score/{task_id}` | Composite quality score |
| POST | `/api/outliers` | Detect IQR outliers |
| POST | `/api/remove-outliers` | Create an outlier-filtered CSV |
| GET | `/health` | Redis and worker readiness |

## Development

```bash
cd backend
python -m venv venv
.\venv\Scripts\activate
pip install -r requirements-dev.txt
cd ..
pytest
ruff check backend/app backend/app/tests
mypy backend/app --ignore-missing-imports --allow-untyped-defs --allow-untyped-globals
cd frontend
npm install
npm run build
```

## Benchmarks

Start the stack, then run:

```bash
python benchmarks/benchmark_pipeline.py --api-url http://localhost:8000 \
  --manage-compose --output benchmarks/results.md
```

The script generates 10K, 100K, 1M, and 5M-row CSVs, tests 1/2/4 workers,
measures upload-to-completion time, samples worker memory through `docker stats`,
and writes a Markdown table. Do not quote benchmark numbers until the script
has completed on the target hardware; no estimates are included in this repo.

## Known limitations

- The service pipeline concatenates chunked CSV reads into a DataFrame, so the
  configured large-file threshold is a safety boundary, not full streaming
  processing.
- Local rate limiting is process-local; distributed deployments should use a
  Redis-backed limiter.
- LocalStorage is not shared across hosts. Use S3/MinIO for horizontally
  scaled workers.
- Redis Compose uses AOF for local durability. Production should use Sentinel
  or a managed Redis service with TLS, authentication, failover, and backups.
- Excel output remains subject to spreadsheet row and cell-size limits.

## Future work

- Replace the in-memory dataframe stages with partitioned processing.
- Add authentication and tenant-scoped artifact authorization.
- Add Prometheus metrics, tracing, and durable task metadata.
- Add a managed object-storage lifecycle policy and resumable uploads.
- Add benchmark trend tracking to CI on representative hardware.

## License

MIT. See [LICENSE](LICENSE).
