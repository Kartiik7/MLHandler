"""Generate CSV workloads and measure end-to-end Celery processing.

Example:
    python benchmarks/benchmark_pipeline.py --api-url http://localhost:8000 \
      --manage-compose --output benchmarks/results.md

The API must be running with Redis and a worker pool. Peak memory is sampled
from `docker stats` when available, or from local Celery process RSS.
"""
from __future__ import annotations

import argparse
import csv
import json
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

import psutil


DEFAULT_SIZES = [10_000, 100_000, 1_000_000, 5_000_000]


def generate_csv(path: Path, rows: int) -> None:
    with path.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.writer(stream)
        writer.writerow(["id", "value", "category", "score"])
        for row_id in range(rows):
            writer.writerow([row_id, row_id % 1000, f"group-{row_id % 20}", (row_id % 100) / 10])


def post_upload(api_url: str, path: Path) -> str:
    boundary = f"----MLHandlerBenchmark{int(time.time() * 1000)}"
    body = path.read_bytes()
    prefix = (
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="file"; filename="{path.name}"\r\n'
        "Content-Type: text/csv\r\n\r\n"
    ).encode()
    payload = prefix + body + f"\r\n--{boundary}--\r\n".encode()
    request = urllib.request.Request(
        f"{api_url.rstrip('/')}/upload",
        data=payload,
        headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=120) as response:
        return json.load(response)["task_id"]


def wait_for_task(api_url: str, task_id: str) -> dict:
    while True:
        with urllib.request.urlopen(f"{api_url.rstrip('/')}/status/{task_id}", timeout=30) as response:
            payload = json.load(response)
        if payload.get("status") in {"done", "error"}:
            return payload
        time.sleep(1)


def scale_workers(count: int) -> None:
    subprocess.run(
        ["docker", "compose", "up", "-d", "--scale", f"worker={count}", "worker"],
        check=True,
        capture_output=True,
        text=True,
    )


def sample_worker_memory(stop: threading.Event, result: dict) -> None:
    peak = 0.0
    while not stop.is_set():
        try:
            ps = subprocess.run(
                ["docker", "compose", "ps", "-q", "worker"],
                check=True,
                capture_output=True,
                text=True,
            )
            container_ids = [line for line in ps.stdout.splitlines() if line]
            if container_ids:
                stats = subprocess.run(
                    ["docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", *container_ids],
                    check=True,
                    capture_output=True,
                    text=True,
                )
                for line in stats.stdout.splitlines():
                    used = line.split("/")[0].strip().upper()
                    multiplier = 1.0
                    if used.endswith("GIB"):
                        multiplier, used = 1024, used[:-3]
                    elif used.endswith("MIB"):
                        used = used[:-3]
                    elif used.endswith("KIB"):
                        multiplier, used = 1 / 1024, used[:-3]
                    peak = max(peak, int(float(used.strip()) * multiplier))
        except (OSError, subprocess.SubprocessError, ValueError):
            container_ids = []
        if not container_ids:
            try:
                for process in psutil.process_iter(["name", "cmdline", "memory_info"]):
                    command = " ".join(process.info.get("cmdline") or [])
                    name = (process.info.get("name") or "").lower()
                    if name in {"python.exe", "celery.exe"} and "app.celery_app" in command:
                        peak = max(peak, process.info["memory_info"].rss / (1024 * 1024))
            except (OSError, psutil.Error):
                pass
        stop.wait(1)
    result["peak_memory_mib"] = round(peak, 1) if peak else None


def run_case(api_url: str, rows: int, workers: int, manage_compose: bool) -> dict:
    if manage_compose:
        scale_workers(workers)
    with tempfile.TemporaryDirectory(prefix="mlhandler-benchmark-") as directory:
        path = Path(directory) / f"synthetic-{rows}.csv"
        generate_csv(path, rows)
        memory: dict[str, float | None] = {}
        stop = threading.Event()
        monitor = threading.Thread(target=sample_worker_memory, args=(stop, memory), daemon=True)
        monitor.start()
        started = time.perf_counter()
        try:
            result = wait_for_task(api_url, post_upload(api_url, path))
        finally:
            stop.set()
            monitor.join(timeout=3)
        if result.get("status") != "done":
            raise RuntimeError(result.get("error", "Task failed"))
        return {
            "rows": rows,
            "workers": workers,
            "seconds": round(time.perf_counter() - started, 2),
            "peak_memory_mib": memory.get("peak_memory_mib", "N/A"),
        }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--api-url", required=True)
    parser.add_argument("--sizes", nargs="+", type=int, default=DEFAULT_SIZES)
    parser.add_argument("--workers", nargs="+", type=int, default=[1, 2, 4])
    parser.add_argument("--manage-compose", action="store_true")
    parser.add_argument("--output", type=Path, default=Path("benchmarks/results.md"))
    args = parser.parse_args()

    results = []
    for workers in args.workers:
        for rows in args.sizes:
            print(f"benchmarking rows={rows} workers={workers}", flush=True)
            try:
                results.append(run_case(args.api_url, rows, workers, args.manage_compose))
            except (OSError, RuntimeError, urllib.error.HTTPError) as error:
                results.append(
                    {
                        "rows": rows,
                        "workers": workers,
                        "seconds": "failed",
                        "peak_memory_mib": "N/A",
                        "error": str(error),
                    }
                )

    lines = [
        "# MLHandler pipeline benchmark",
        "",
        "Measured end-to-end from upload acceptance through Celery task completion.",
        "",
        "| Rows | Celery workers | Time (s) | Peak worker memory (MiB) |",
        "|---:|---:|---:|---:|",
    ]
    for item in results:
        seconds = item["seconds"]
        formatted_seconds = seconds if isinstance(seconds, str) else f"{seconds:.2f}"
        lines.append(
            f"| {item['rows']:,} | {item['workers']} | {formatted_seconds} | "
            f"{item['peak_memory_mib']} |"
        )
    args.output.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"wrote {args.output}")


if __name__ == "__main__":
    main()
