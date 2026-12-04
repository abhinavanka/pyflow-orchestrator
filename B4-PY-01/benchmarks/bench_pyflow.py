"""PyFlow benchmark: engine throughput, parallel speed-up and persisted API runs.

Run from the B4-PY-01 folder:   python benchmarks/bench_pyflow.py
Writes benchmarks/results_pyflow.md. Everything runs in this one process (no network),
on a temporary SQLite database unless PYFLOW_DATABASE_URL is already set.
"""

from __future__ import annotations

import asyncio
import os
import platform
import statistics
import sys
import tempfile
import time
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

TEMP_DIR = tempfile.mkdtemp(prefix="pyflow-bench-")
if "PYFLOW_DATABASE_URL" not in os.environ:
    os.environ["PYFLOW_DATABASE_URL"] = f"sqlite:///{Path(TEMP_DIR, 'bench.db').as_posix()}"
os.environ.pop("PYFLOW_SEED_EXAMPLES", None)

from fastapi.testclient import TestClient  # noqa: E402

from pyflow import DAG, run_dag  # noqa: E402
from pyflow.api.main import app  # noqa: E402

REPEATS = 5


def build_chain(length: int) -> DAG:
    dag = DAG("chain")
    previous = None
    for i in range(length):
        task = dag.add_task(f"t{i}", lambda: "ok")
        if previous is not None:
            previous.set_downstream(task)
        previous = task
    return dag


def build_fan(width: int, fn=lambda: "ok") -> DAG:
    dag = DAG("fan")
    root = dag.add_task("root", lambda: "ok")
    sink = dag.add_task("sink", lambda: "ok")
    for i in range(width):
        leaf = dag.add_task(f"leaf{i}", fn)
        root.set_downstream(leaf)
        leaf.set_downstream(sink)
    return dag


def timed(make_dag, concurrency: int) -> float:
    dag = make_dag()
    started = time.perf_counter()
    result = asyncio.run(run_dag(dag, max_concurrency=concurrency))
    elapsed = time.perf_counter() - started
    assert result.success, "benchmark DAG failed"
    return elapsed


def median_of(make_dag, concurrency: int) -> float:
    timed(make_dag, concurrency)  # warm-up
    return statistics.median(timed(make_dag, concurrency) for _ in range(REPEATS))


def sleep_task():
    time.sleep(0.5)


def engine_benchmarks() -> list[tuple[str, str, str]]:
    rows = []

    t = median_of(lambda: build_chain(200), 4)
    rows.append(("Sequential chain, 200 tasks", f"{t:.3f} s", f"{200 / t:,.0f} tasks/s ({t / 200 * 1000:.2f} ms per task)"))

    t = median_of(lambda: build_fan(500), 50)
    rows.append(("Fan-out/fan-in, 502 tasks, concurrency 50", f"{t:.3f} s", f"{502 / t:,.0f} tasks/s"))

    serial = 20 * 0.5
    t = median_of(lambda: build_fan(20, sleep_task), 20)
    rows.append((
        "20 parallel tasks x 0.5 s sleep, concurrency 20",
        f"{t:.2f} s",
        f"{serial / t:.1f}x faster than running them one after another ({serial:.0f} s)",
    ))
    return rows


def pct(values: list[float], p: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(len(ordered) * p))]


def api_benchmarks() -> list[tuple[str, str, str]]:
    rows = []
    with TestClient(app) as client:
        definition = {
            "dag_id": "bench_dag",
            "tasks": [{"task_id": "start", "operation": "echo"}]
            + [
                {"task_id": f"step{i}", "operation": "add", "params": {"values": [i, 1]}, "depends_on": ["start"]}
                for i in range(18)
            ]
            + [{"task_id": "end", "operation": "echo", "depends_on": [f"step{i}" for i in range(18)]}],
        }
        assert client.post("/dags", json=definition).status_code == 201

        for _ in range(3):
            client.get("/health")
        latencies = []
        for _ in range(200):
            started = time.perf_counter()
            client.get("/health")
            latencies.append((time.perf_counter() - started) * 1000)
        rows.append(("GET /health, 200 calls", f"p50 {statistics.median(latencies):.1f} ms", f"p95 {pct(latencies, 0.95):.1f} ms"))

        # A full persisted run: 20 tasks, every state change written to the database.
        durations = []
        for _ in range(10):
            started = time.perf_counter()
            response = client.post("/dags/bench_dag/runs?wait=true")
            durations.append(time.perf_counter() - started)
            assert response.status_code == 201 and response.json()["status"] == "success", response.text
        rows.append((
            "Persisted run of a 20-task DAG (POST ?wait=true), 10 runs",
            f"p50 {statistics.median(durations) * 1000:.0f} ms",
            f"p95 {pct(durations, 0.95) * 1000:.0f} ms ({20 / statistics.median(durations):,.0f} tasks/s with database writes)",
        ))

        for _ in range(100):  # more history so the list endpoints have something to do
            client.post("/dags/bench_dag/runs?wait=true")

        for path in ("/runs", "/dags", "/metrics"):
            latencies = []
            for _ in range(30):
                started = time.perf_counter()
                response = client.get(path)
                latencies.append((time.perf_counter() - started) * 1000)
                assert response.status_code == 200
            rows.append((f"GET {path} with ~110 runs stored, 30 calls", f"p50 {statistics.median(latencies):.1f} ms", f"p95 {pct(latencies, 0.95):.1f} ms"))
    return rows


def main() -> None:
    database = "PostgreSQL" if os.environ["PYFLOW_DATABASE_URL"].startswith("postgres") else "SQLite (temporary file)"
    print("Running PyFlow benchmark (about 1 minute)...")
    engine_rows = engine_benchmarks()
    api_rows = api_benchmarks()

    lines = [
        "# PyFlow benchmark results",
        "",
        f"Measured on {date.today().isoformat()} with Python {platform.python_version()} on {platform.system()} {platform.release()}, database: {database}.",
        "Each engine figure is the median of 5 runs after a warm-up. The API figures call the app in-process (no network), so real latency adds network time.",
        "",
        "## Engine",
        "",
        "| Scenario | Time | Result |",
        "|---|---:|---|",
    ]
    lines += [f"| {a} | {b} | {c} |" for a, b, c in engine_rows]
    lines += ["", "## API and persistence", "", "| Scenario | Median | Detail |", "|---|---:|---|"]
    lines += [f"| {a} | {b} | {c} |" for a, b, c in api_rows]
    lines.append("")
    text = "\n".join(lines)
    print()
    print(text)
    Path(__file__).with_name("results_pyflow.md").write_text(text, encoding="utf-8")
    print("Saved benchmarks/results_pyflow.md")


if __name__ == "__main__":
    main()
