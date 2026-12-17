# MLHandler

MLHandler is an asynchronous data preparation API and browser application. It accepts CSV files, runs a configurable pandas pipeline in Celery workers, and returns cleaned data, quality reports, profiling results, and a replayable transformation script.

## Problem

Data cleaning is often repeated manually, detached from the original file, and difficult to audit. MLHandler makes those transformations configurable, reports what changed, and keeps request handling responsive while datasets are processed in the background.

## Architecture

```mermaid
flowchart LR
    U[React and TypeScript UI] -->|CSV and config| A[FastAPI API]
    U <-->|progress and failures| A
    A -->|enqueue task| R[(Redis)]
    R --> C[Celery workers]
    C --> P[Data pipeline]
    P --> S[(Local or S3-compatible storage)]
    A --> S
    U -->|status, reports, downloads, replay| A
```

The pipeline runs eight stages: loading, field mapping, semantic inference, type fixing, cleaning, validation, outlier handling, and profiling. The reporter builds the output report, while lineage records the transformations used for inspection and script generation. Details are in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Request flow

1. The browser sends a multipart CSV upload and JSON or YAML configuration to `POST /upload`.
2. FastAPI checks the file, stores it, and queues a Celery task through Redis. It returns a task ID without waiting for processing.
3. A worker loads the CSV, runs each configured pipeline stage, records lineage, and stores the cleaned CSV and report artifacts.
4. The UI receives progress and terminal status over `WS /ws/{task_id}`. It can use `GET /status/{task_id}` to recover if the socket disconnects.
5. The UI can download results, inspect data quality and lineage, compare datasets, or download a Python reproduction script.

## Setup

### Docker Compose

```powershell
Copy-Item backend/.env.example backend/.env
docker compose up --build
```

The frontend is at `http://localhost:3000`; the API and Swagger UI are at `http://localhost:8000` and `/docs`. Flower is at `http://localhost:5555`. MinIO is included for optional S3-compatible storage.

API-key enforcement is disabled by default for local development. Set `REQUIRE_API_KEY=true` and `API_KEY` in `backend/.env` to protect API routes. Set `ALLOWED_ORIGINS` to a comma-separated origin allowlist for your deployment.

### Local development

```powershell
cd backend
python -m venv venv
.\venv\Scripts\Activate.ps1
python -m pip install -r requirements-dev.txt
cd ..
docker compose up redis
```

Run the API and a worker in separate terminals from `backend/`:

```powershell
python -m uvicorn app.main:app --reload
celery -A app.celery_app worker --loglevel=info
```

In another terminal, install frontend dependencies and run the Vite server:

```powershell
cd frontend
npm ci
npm run dev
```

## API

All `task_id` path parameters must be UUIDs. JSON errors contain `error` and `detail`; successful response shapes are documented in [docs/api.md](docs/api.md).

| Method | Endpoint | Purpose |
|---|---|---|
| POST | `/upload` | Validate a CSV and queue processing |
| GET | `/status/{task_id}` | Poll queued, processing, completed, or failed state |
| WS | `/ws/{task_id}` | Stream task progress and terminal status |
| GET | `/download/{task_id}?format=csv\|parquet\|excel` | Download a processed dataset |
| GET | `/reproduce/{task_id}` | Download a Python script replaying lineage-recorded transforms |
| GET | `/lineage/{task_id}` | Read transformation lineage |
| GET | `/column-stats/{task_id}` | Inspect column types and statistics |
| GET | `/quality-score/{task_id}` | Read quality score and dimension breakdown |
| GET | `/compare/{task_id_a}/{task_id_b}` | Compare datasets and report schema drift |
| GET | `/datasets` | List completed datasets |
| GET | `/histogram/{task_id}/{column}` | Read a numeric column histogram |
| GET | `/correlation/{task_id}` | Read the numeric correlation matrix |
| POST | `/api/outliers` | Detect IQR outliers |
| POST | `/api/remove-outliers` | Create an outlier-filtered CSV |
| GET | `/health` | Check Redis and Celery worker readiness |

## Tests and checks

From the repository root:

```powershell
python -m pip install -r backend/requirements-dev.txt
ruff check backend/app backend/app/tests scripts
mypy backend/app scripts/benchmark.py --ignore-missing-imports --allow-untyped-defs --allow-untyped-globals
python -m pytest backend --cov=app.services --cov-report=term-missing --cov-fail-under=70
cd frontend
npm ci
npm run build
```

GitHub Actions runs lint, type checking, backend tests with service coverage, the frontend build, and backend/worker/frontend Docker builds on pushes and pull requests.

## Benchmarks

Run the benchmark harness from the repository root:

```powershell
python scripts/benchmark.py --output docs/BENCHMARKS.md
```

It generates 10K, 100K, 1M, and 5M-row CSVs and measures upload-to-task-completion time and aggregate Celery worker RSS. The recorded results are single sequential runs with one, two, and four Windows `solo` worker processes; worker count does not parallelize an individual task. The script starts an isolated local Redis/API/worker stack. CSV generation time is excluded. See [docs/BENCHMARKS.md](docs/BENCHMARKS.md) for the measurements, machine specs, and Excel row-limit note.

## Known limitations

- Processing uses pandas DataFrames; chunked CSV loading currently concatenates chunks in memory rather than streaming every pipeline stage.
- The API rate limiter is process-local, so multiple API instances do not share one quota.
- Local storage is not shared between hosts; use S3-compatible storage when API and workers run on separate machines.
- Excel has a per-sheet row limit. For larger datasets, the pipeline skips the Excel artifact while keeping CSV and Parquet outputs.
- Local Redis persistence is intended for development, not high availability.

## Future work

- Add streaming or partitioned processing for larger-than-memory datasets.
- Replace process-local rate limiting with a shared Redis limiter.
- Add tenant-scoped authorization for tasks and generated artifacts.
- Add distributed tracing and production metrics.
- Automate benchmark trend tracking on a stable runner.

## License

MIT. See [LICENSE](LICENSE).
