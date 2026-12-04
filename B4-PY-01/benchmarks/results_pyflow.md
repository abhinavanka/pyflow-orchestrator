# PyFlow benchmark results

Measured on 2026-12-04 with Python 3.14.7 on Windows 11, database: SQLite (temporary file).
Each engine figure is the median of 5 runs after a warm-up. The API figures call the app in-process (no network), so real latency adds network time.

## Engine

| Scenario | Time | Result |
|---|---:|---|
| Sequential chain, 200 tasks | 0.015 s | 13,169 tasks/s (0.08 ms per task) |
| Fan-out/fan-in, 502 tasks, concurrency 50 | 0.024 s | 20,669 tasks/s |
| 20 parallel tasks x 0.5 s sleep, concurrency 20 | 0.52 s | 19.1x faster than running them one after another (10 s) |

## API and persistence

| Scenario | Median | Detail |
|---|---:|---|
| GET /health, 200 calls | p50 2.2 ms | p95 4.0 ms |
| Persisted run of a 20-task DAG (POST ?wait=true), 10 runs | p50 473 ms | p95 769 ms (42 tasks/s with database writes) |
| GET /runs with ~110 runs stored, 30 calls | p50 43.1 ms | p95 64.3 ms |
| GET /dags with ~110 runs stored, 30 calls | p50 2.4 ms | p95 2.7 ms |
| GET /metrics with ~110 runs stored, 30 calls | p50 2.5 ms | p95 3.0 ms |
