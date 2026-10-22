# MLHandler pipeline benchmark

Measured locally on Windows from upload acceptance through Celery task completion.
Workers used the solo pool; peak memory is the maximum RSS observed for a worker
process during each case.

| Rows | Celery workers | Time (s) | Peak worker memory (MiB) |
|---:|---:|---:|---:|
| 10,000 | 1 | 1.27 | 1185.6 |
| 100,000 | 1 | 4.38 | 1325.7 |
| 1,000,000 | 1 | 49.38 | 1603.0 |
| 10,000 | 2 | 1.39 | 173.1 |
| 100,000 | 2 | 4.30 | 271.6 |
| 1,000,000 | 2 | 43.48 | 1601.7 |
| 10,000 | 4 | 1.30 | 1221.0 |
| 100,000 | 4 | 5.67 | 1316.8 |
| 1,000,000 | 4 | 46.57 | 1476.6 |
| 5,000,000 | 1 | failed | N/A |

The 5-million-row case returned HTTP 500 from the local API before completion,
so it is intentionally not used for performance claims. Docker was unavailable
for this run; worker counts were managed as separate local Celery processes.
