"""Command-line client for the PyFlow Orchestrator API.

Talks to a running API (default http://localhost:8000; override with the
PYFLOW_URL environment variable).
"""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any

import httpx
import typer

app = typer.Typer(help="PyFlow Orchestrator CLI", no_args_is_help=True)

ACTIVE_STATUSES = {"pending", "running", "paused"}


def base_url() -> str:
    return os.environ.get("PYFLOW_URL", "http://localhost:8000").rstrip("/")


def _send(method: str, path: str, **kwargs: Any) -> httpx.Response:
    return httpx.request(method, base_url() + path, timeout=30, **kwargs)


def _call(method: str, path: str, **kwargs: Any) -> Any:
    """Send a request; print a clean error and exit non-zero on failure."""
    try:
        response = _send(method, path, **kwargs)
    except httpx.HTTPError as exc:
        typer.echo(f"Cannot reach the PyFlow API at {base_url()}: {exc}", err=True)
        raise typer.Exit(2)

    if response.status_code >= 400:
        try:
            detail = response.json().get("detail", response.text)
        except ValueError:
            detail = response.text
        typer.echo(f"Error {response.status_code}: {detail}", err=True)
        raise typer.Exit(1)

    if response.status_code == 204 or not response.content:
        return None
    return response.json()


def _print_run(run: dict[str, Any]) -> None:
    typer.echo(f"Run {run['run_id']}  dag={run['dag_id']}  status={run['status']}")
    for name, task in run["tasks"].items():
        line = f"  {name:<24} {task['state']:<10} attempts={task['attempts']}"
        if task["duration_seconds"] is not None:
            line += f"  {task['duration_seconds']:.2f}s"
        typer.echo(line)
        if task["error"]:
            typer.echo(f"    error: {task['error']}")


@app.command()
def submit(file: Path = typer.Argument(..., help="Path to a DAG definition JSON file")):
    """Create a workflow from a JSON definition."""
    try:
        definition = json.loads(file.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        typer.echo(f"Cannot read {file}: {exc}", err=True)
        raise typer.Exit(1)
    result = _call("POST", "/dags", json=definition)
    typer.echo(f"Created DAG {result['dag_id']} ({result['task_count']} tasks)")


@app.command()
def dags():
    """List all workflows."""
    items = _call("GET", "/dags")
    if not items:
        typer.echo("No DAGs yet.")
        return
    for item in items:
        state = "paused" if item["is_paused"] else "active"
        typer.echo(f"{item['dag_id']:<28} {item['task_count']:>3} tasks  {state}")


@app.command()
def trigger(
    dag_id: str,
    wait: bool = typer.Option(False, "--wait", help="Wait for the run to finish"),
):
    """Start a run of a workflow."""
    run = _call("POST", f"/dags/{dag_id}/runs", params={"wait": wait})
    typer.echo(f"Run started: {run['run_id']}")
    if wait:
        _print_run(run)


@app.command()
def status(
    run_id: str,
    watch: bool = typer.Option(False, "--watch", help="Poll until the run finishes"),
    interval: float = typer.Option(2.0, "--interval", help="Seconds between polls"),
):
    """Show the status of a run."""
    run = _call("GET", f"/runs/{run_id}")
    while watch and run["status"] in ACTIVE_STATUSES:
        done = sum(1 for t in run["tasks"].values() if t["state"] not in ("pending", "running"))
        typer.echo(f"  status={run['status']}  tasks finished: {done}/{len(run['tasks'])}")
        time.sleep(interval)
        run = _call("GET", f"/runs/{run_id}")
    _print_run(run)


@app.command()
def runs(
    dag_id: str | None = typer.Option(None, "--dag-id", help="Filter by workflow"),
    status: str | None = typer.Option(None, "--status", help="Filter by status"),
):
    """List runs, optionally filtered."""
    params = {k: v for k, v in {"dag_id": dag_id, "status": status}.items() if v}
    items = _call("GET", "/runs", params=params)
    if not items:
        typer.echo("No runs found.")
        return
    for item in items:
        typer.echo(f"{item['run_id']}  {item['dag_id']:<24} {item['status']:<10} {item['started_at']}")


@app.command("pause-run")
def pause_run(run_id: str):
    """Pause an active run (running tasks finish, no new task starts)."""
    _call("POST", f"/runs/{run_id}/pause")
    typer.echo(f"Run {run_id} paused")


@app.command("resume-run")
def resume_run(run_id: str):
    """Resume a paused run."""
    _call("POST", f"/runs/{run_id}/resume")
    typer.echo(f"Run {run_id} resumed")


@app.command("pause-dag")
def pause_dag(dag_id: str):
    """Block a workflow from being triggered."""
    _call("POST", f"/dags/{dag_id}/pause")
    typer.echo(f"DAG {dag_id} paused")


@app.command("resume-dag")
def resume_dag(dag_id: str):
    """Allow a paused workflow to be triggered again."""
    _call("POST", f"/dags/{dag_id}/resume")
    typer.echo(f"DAG {dag_id} resumed")


@app.command()
def backfill(
    dag_id: str,
    start: str = typer.Option(..., "--start", help="e.g. 2026-01-01T00:00:00+00:00"),
    end: str = typer.Option(..., "--end", help="e.g. 2026-01-01T02:00:00+00:00"),
):
    """Run a scheduled workflow over a historical date range."""
    result = _call("POST", f"/dags/{dag_id}/backfill", json={"start_date": start, "end_date": end})
    typer.echo(f"Backfill: {result['created_count']} created, {result['skipped_count']} skipped")


if __name__ == "__main__":
    app()