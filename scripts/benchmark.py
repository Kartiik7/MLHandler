"""Measure CSV upload-to-completion time and Celery worker memory.

For a self-contained local run (requires redis-server.exe on Windows or
redis-server on PATH):

    python scripts/benchmark.py --output docs/BENCHMARKS.md

Alternatively, point at an already running MLHandler deployment with
``--api-url``. The worker count is managed only in local mode; for a remote
deployment, set the pool size yourself and pass ``--workers`` accordingly.
"""
from __future__ import annotations

import argparse
import csv
from datetime import datetime
import json
import os
import platform
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

import psutil


DEFAULT_SIZES = (10_000, 100_000, 1_000_000, 5_000_000)
DEFAULT_WORKERS = (1, 2, 4)


def generate_csv(path: Path, rows: int) -> None:
    """Write a deterministic, mixed numeric/categorical benchmark dataset."""
    with path.open("w", newline="", encoding="utf-8") as output:
        writer = csv.writer(output)
        writer.writerow(("id", "value", "category", "score"))
        for row_id in range(rows):
            writer.writerow((row_id, row_id % 1000, f"group-{row_id % 20}", (row_id % 100) / 10))


def _free_port() -> int:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return int(listener.getsockname()[1])


def _request_json(url: str, timeout: float = 10) -> dict[str, Any]:
    with urllib.request.urlopen(url, timeout=timeout) as response:
        return json.load(response)


def _upload(api_url: str, csv_path: Path) -> str:
    boundary = f"----MLHandlerBenchmark{time.time_ns()}"
    payload = csv_path.read_bytes()
    multipart = (
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="file"; filename="{csv_path.name}"\r\n'
        "Content-Type: text/csv\r\n\r\n"
    ).encode() + payload + f"\r\n--{boundary}--\r\n".encode()
    request = urllib.request.Request(
        f"{api_url.rstrip('/')}/upload",
        data=multipart,
        headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=600) as response:
        return json.load(response)["task_id"]


def _wait_for_task(api_url: str, task_id: str) -> dict[str, Any]:
    deadline = time.monotonic() + 60 * 60
    while time.monotonic() < deadline:
        result = _request_json(f"{api_url.rstrip('/')}/status/{task_id}", timeout=30)
        if result.get("status") in {"done", "error"}:
            return result
        time.sleep(0.25)
    raise TimeoutError(f"Task {task_id} did not finish within one hour")


class WorkerMemorySampler:
    """Sample aggregate RSS for the configured Celery worker processes."""

    def __init__(self, processes: list[subprocess.Popen[Any]]) -> None:
        self.processes = processes
        self.stop_event = threading.Event()
        self.peak_mib = 0.0
        self.thread = threading.Thread(target=self._sample, daemon=True)

    def start(self) -> None:
        self.thread.start()

    def stop(self) -> float | None:
        self.stop_event.set()
        self.thread.join(timeout=5)
        return round(self.peak_mib, 1) if self.peak_mib else None

    def _sample(self) -> None:
        while not self.stop_event.is_set():
            total_rss = 0
            for process in self.processes:
                try:
                    root = psutil.Process(process.pid)
                    total_rss += root.memory_info().rss
                    total_rss += sum(child.memory_info().rss for child in root.children(recursive=True))
                except (psutil.Error, OSError):
                    continue
            self.peak_mib = max(self.peak_mib, total_rss / (1024 * 1024))
            self.stop_event.wait(0.5)


class LocalStack:
    """Start an isolated Redis, API, and one or more local Celery workers."""

    def __init__(self, temp_root: Path) -> None:
        self.temp_root = temp_root
        self.redis_port = _free_port()
        self.api_port = _free_port()
        self.api_url = f"http://127.0.0.1:{self.api_port}"
        self.redis_url = f"redis://127.0.0.1:{self.redis_port}/0"
        self.redis_process: subprocess.Popen[Any] | None = None
        self.api_process: subprocess.Popen[Any] | None = None
        self.worker_processes: list[subprocess.Popen[Any]] = []
        self.log_streams: list[Any] = []
        self.environment = os.environ.copy()
        self.environment.update(
            {
                "REDIS_URL": self.redis_url,
                "DOWNLOADS_DIR": str(temp_root / "downloads"),
                "TEMP_DIR": str(temp_root / "temp"),
                "LOGS_DIR": str(temp_root / "logs"),
                "MAX_UPLOAD_SIZE_MB": "512",
                "LARGE_FILE_THRESHOLD_BYTES": str(1024**3),
                "RATE_LIMIT_REQUESTS": "100",
                "REQUIRE_API_KEY": "false",
            }
        )

    def start(self) -> None:
        redis_binary = shutil.which("redis-server") or shutil.which("redis-server.exe")
        if not redis_binary:
            raise RuntimeError("redis-server was not found; install Redis or use --api-url")
        self.redis_process = subprocess.Popen(
            [redis_binary, "--bind", "127.0.0.1", "--port", str(self.redis_port), "--save", "", "--appendonly", "no"],
            stdout=self._open_log("redis.log"),
            stderr=subprocess.STDOUT,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        self._wait_ready(f"redis://127.0.0.1:{self.redis_port}/0")
        backend = Path(__file__).resolve().parents[1] / "backend"
        self.api_process = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "app.main:app", "--host", "127.0.0.1", "--port", str(self.api_port)],
            cwd=backend,
            env=self.environment,
            stdout=self._open_log("api.log"),
            stderr=subprocess.STDOUT,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        self._wait_api()

    @staticmethod
    def _wait_ready(redis_url: str) -> None:
        import redis

        client = redis.Redis.from_url(redis_url, socket_timeout=1)
        if client is None:
            raise RuntimeError("Redis client could not be created")
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            try:
                if client.ping():
                    return
            except redis.RedisError:
                time.sleep(0.25)
        raise RuntimeError("Benchmark Redis did not start")

    def _wait_api(self) -> None:
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if self.api_process and self.api_process.poll() is not None:
                raise RuntimeError("Benchmark API exited during startup")
            try:
                _request_json(f"{self.api_url}/health")
                return
            except (OSError, urllib.error.URLError, TimeoutError):
                time.sleep(0.5)
        raise RuntimeError("Benchmark API did not start")

    def set_workers(self, count: int) -> list[subprocess.Popen[Any]]:
        self.stop_workers()
        backend = Path(__file__).resolve().parents[1] / "backend"
        host = socket.gethostname()
        for number in range(1, count + 1):
            self.worker_processes.append(
                subprocess.Popen(
                    [
                        sys.executable,
                        "-m",
                        "celery",
                        "-A",
                        "app.celery_app:celery_app",
                        "worker",
                        "--pool=solo",
                        "--loglevel=WARNING",
                        f"--hostname=benchmark-{number}@{host}",
                        "--without-gossip",
                        "--without-mingle",
                    ],
                    cwd=backend,
                    env=self.environment,
                    stdout=self._open_log(f"worker-{number}.log"),
                    stderr=subprocess.STDOUT,
                    creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
                )
            )
        self._wait_workers(count)
        return list(self.worker_processes)

    def _open_log(self, filename: str) -> Any:
        stream = (self.temp_root / filename).open("a", encoding="utf-8")
        self.log_streams.append(stream)
        return stream

    def _wait_workers(self, expected: int) -> None:
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if any(process.poll() is not None for process in self.worker_processes):
                raise RuntimeError("A benchmark Celery worker exited during startup")
            try:
                workers = _request_json(f"{self.api_url}/health").get("workers", [])
                if sum(name.startswith("benchmark-") for name in workers) >= expected:
                    return
            except (OSError, urllib.error.URLError, TimeoutError):
                pass
            time.sleep(0.5)
        raise RuntimeError(f"Celery workers did not become ready (wanted {expected})")

    def stop_workers(self) -> None:
        processes, self.worker_processes = self.worker_processes, []
        for process in processes:
            if process.poll() is None:
                process.terminate()
        for process in processes:
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()

    def close(self) -> None:
        self.stop_workers()
        for process in (self.api_process, self.redis_process):
            if process and process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
        for stream in self.log_streams:
            stream.close()


def run_case(api_url: str, rows: int, workers: int, worker_processes: list[subprocess.Popen[Any]]) -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix="mlhandler-benchmark-input-") as directory:
        csv_path = Path(directory) / f"synthetic-{rows}.csv"
        generate_csv(csv_path, rows)
        sampler = WorkerMemorySampler(worker_processes)
        sampler.start()
        started = time.perf_counter()
        try:
            task_id = _upload(api_url, csv_path)
            result = _wait_for_task(api_url, task_id)
            elapsed_seconds = round(time.perf_counter() - started, 2)
            if result.get("status") != "done":
                raise RuntimeError(result.get("error", "Pipeline task failed"))
            return {
                "rows": rows,
                "workers": workers,
                "seconds": elapsed_seconds,
                "peak_worker_mib": sampler.stop(),
                "status": "measured",
            }
        finally:
            sampler.stop()


def machine_specs() -> dict[str, Any]:
    return {
        "benchmark_date": datetime.now().astimezone().date().isoformat(),
        "platform": platform.platform(),
        "processor": platform.processor() or "not reported by OS",
        "physical_cores": psutil.cpu_count(logical=False),
        "logical_processors": psutil.cpu_count(logical=True),
        "installed_memory_gib": round(psutil.virtual_memory().total / (1024**3), 2),
        "python": platform.python_version(),
    }


def write_report(path: Path, results: list[dict[str, Any]], specs: dict[str, Any]) -> None:
    lines = [
        "# MLHandler pipeline benchmarks",
        "",
        "Times measure upload start through successful Celery task completion. Peak memory is the sampled aggregate RSS of the Celery worker processes; CSV generation is excluded.",
        "",
        "Each cell is one sequential task run. Windows measurements use separate Celery `solo` worker processes; worker count does not parallelize one task. Treat timings as a single-run observation, not a statistical estimate.",
        "",
        "## Machine",
        "",
    ]
    lines.extend(f"- **{key.replace('_', ' ').title()}:** {value}" for key, value in specs.items())
    lines.extend(
        [
            "",
            "## Results",
            "",
        "The Excel artifact is skipped above Excel's 1,048,576-row per-sheet limit; CSV and Parquet processing continues.",
        "",
            "| Rows | Celery workers | End-to-end seconds | Peak worker RSS (MiB) | Status |",
            "|---:|---:|---:|---:|---|",
        ]
    )
    for item in results:
        seconds = item.get("seconds", "not measured")
        memory = item.get("peak_worker_mib", "not measured")
        lines.append(
            f"| {item['rows']:,} | {item['workers']} | {seconds} | {memory} | {item.get('status', 'not measured')} |"
        )
    failed = [item for item in results if item.get("status") == "failed"]
    if failed:
        lines.extend(["", "## Failed cases", ""])
        lines.extend(
            f"- **{item['rows']:,} rows, {item['workers']} workers:** `{item.get('error', 'unknown error')}`"
            for item in failed
        )
    lines.extend(["", "## Reproduction", "", "Run `python scripts/benchmark.py --output docs/BENCHMARKS.md` from the repository root.", ""])
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines), encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api-url", help="Use an already running MLHandler API instead of starting a local stack")
    parser.add_argument("--sizes", nargs="+", type=int, default=DEFAULT_SIZES)
    parser.add_argument("--workers", nargs="+", type=int, default=DEFAULT_WORKERS)
    parser.add_argument("--output", type=Path, default=Path("docs/BENCHMARKS.md"))
    args = parser.parse_args()
    specs = machine_specs()
    results: list[dict[str, Any]] = []
    stack: LocalStack | None = None
    try:
        if args.api_url:
            api_url = args.api_url
            worker_processes: list[subprocess.Popen[Any]] = []
        else:
            temp_root = Path(tempfile.mkdtemp(prefix="mlhandler-benchmark-stack-"))
            stack = LocalStack(temp_root)
            stack.start()
            api_url = stack.api_url
            worker_processes = []

        for workers in args.workers:
            if workers < 1:
                raise ValueError("Worker counts must be positive")
            if stack:
                worker_processes = stack.set_workers(workers)
            for rows in args.sizes:
                print(f"benchmarking rows={rows} workers={workers}", flush=True)
                try:
                    results.append(run_case(api_url, rows, workers, worker_processes))
                except (OSError, RuntimeError, TimeoutError, urllib.error.URLError) as error:
                    print(f"benchmark failed: {error}", flush=True)
                    results.append({"rows": rows, "workers": workers, "status": "failed", "error": str(error)})
    finally:
        if stack:
            stack.close()
    write_report(args.output, results, specs)
    print(f"wrote {args.output}")


if __name__ == "__main__":
    main()
