# MLHandler pipeline benchmarks

Times measure upload start through successful Celery task completion. Peak memory is the sampled aggregate RSS of the Celery worker processes; CSV generation is excluded.

## Machine

- **Benchmark Date:** 2026-10-26
- **Platform:** Windows-11-10.0.26300-SP0
- **Processor:** Intel64 Family 6 Model 186 Stepping 2, GenuineIntel
- **Physical Cores:** 8
- **Logical Processors:** 12
- **Installed Memory Gib:** 15.64
- **Python:** 3.14.2

## Results

Each cell is one sequential task run. Windows measurements use separate Celery `solo` worker processes; worker count does not parallelize one task. Treat timings as a single-run observation, not a statistical estimate.

The Excel artifact is skipped above Excel's 1,048,576-row per-sheet limit; CSV and Parquet processing continues.

| Rows | Celery workers | End-to-end seconds | Peak worker RSS (MiB) | Status |
|---:|---:|---:|---:|---|
| 10,000 | 1 | 3.71 | 162.6 | measured |
| 100,000 | 1 | 21.14 | 296.1 | measured |
| 1,000,000 | 1 | 190.91 | 1745.7 | measured |
| 5,000,000 | 1 | 101.76 | 2303.7 | measured |
| 10,000 | 2 | 2.76 | 237.1 | measured |
| 100,000 | 2 | 10.74 | 459.9 | measured |
| 1,000,000 | 2 | 184.04 | 2062.0 | measured |
| 5,000,000 | 2 | 127.01 | 3134.0 | measured |
| 10,000 | 4 | 2.53 | 388.8 | measured |
| 100,000 | 4 | 23.03 | 608.0 | measured |
| 1,000,000 | 4 | 206.7 | 2078.4 | measured |
| 5,000,000 | 4 | 49.8 | 3210.3 | measured |

## Reproduction

Run `python scripts/benchmark.py --output docs/BENCHMARKS.md` from the repository root.
