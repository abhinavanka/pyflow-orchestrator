"""FastAPI endpoints for the PyFlow Orchestrator.

Workflows and run history are stored in the database (PostgreSQL in Docker),
so they survive restarts. Runs execute in the background; their state is
written to the database as they progress.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Any
import os
from pathlib import Path
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import RedirectResponse
from fastapi.staticfiles import StaticFiles
from starlette.exceptions import HTTPException as StarletteHTTPException
from fastapi import Depends, FastAPI, HTTPException, Response
from pydantic import BaseModel, model_validator
from croniter import croniter
from sqlalchemy.exc import IntegrityError
from sqlalchemy import select
from sqlalchemy.orm import Session, selectinload

from pyflow import __version__, runner
from pyflow.db import DagRecord, RunRecord, TaskLogRecord, get_session, init_db
from pyflow.definitions import DAGDefinition, build_dag
from pyflow.scheduler import start_scheduler, stop_scheduler
from pyflow.seed import seed_examples


@asynccontextmanager
async def lifespan(_: FastAPI):
    init_db()
    runner.mark_interrupted_runs()

    if os.getenv("PYFLOW_SEED_EXAMPLES") == "1":
        seed_examples()

    scheduler_task = start_scheduler()

    try:
        yield
    finally:
        await stop_scheduler(scheduler_task)


class BackfillRequest(BaseModel):
    start_date: datetime
    end_date: datetime

    @model_validator(mode="after")
    def validate_dates(self):
        if self.start_date.tzinfo is None or self.start_date.utcoffset() is None:
            raise ValueError("start_date must include a timezone.")

        if self.end_date.tzinfo is None or self.end_date.utcoffset() is None:
            raise ValueError("end_date must include a timezone.")
        if self.start_date > self.end_date:
            raise ValueError("start_date must be before or equal to end_date.")
        return self

app = FastAPI(
    title="PyFlow Orchestrator",
    description="Create, execute, and monitor task workflows.",
    version=__version__,
    lifespan=lifespan,
)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:5173", "http://127.0.0.1:5173"],
    allow_methods=["*"],
    allow_headers=["*"],
)


def _iso(value: datetime | None) -> str | None:
    """ISO timestamp in UTC, treating naive datetimes (some databases) as UTC."""
    if value is None:
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat()


def run_to_dict(run: RunRecord) -> dict[str, Any]:
    return {
        "run_id": run.run_id,
        "dag_id": run.dag_id,
        "status": run.status,
        "started_at": _iso(run.started_at),
        "finished_at": _iso(run.finished_at),
        "scheduled_for": _iso(run.scheduled_for),
        "tasks": {
            task.task_id: {
                "state": task.state,
                "attempts": task.attempts,
                "started_at": _iso(task.started_at),
                "finished_at": _iso(task.finished_at),
                "duration_seconds": task.duration_seconds,
                "result": task.result,
                "error": task.error,
            }
            for task in run.tasks
        },
    }


def dag_summary(record: DagRecord) -> dict[str, Any]:
    tasks = [task["task_id"] for task in record.definition["tasks"]]
    return {
        "dag_id": record.dag_id,
        "description": record.description,
        "is_paused": record.is_paused,
                "schedule": record.definition.get("schedule"),
        "task_count": len(tasks),
        "tasks": tasks,
    }


def _get_dag_or_404(session: Session, dag_id: str) -> DagRecord:
    record = session.get(DagRecord, dag_id)
    if record is None:
        raise HTTPException(status_code=404, detail="DAG not found")
    return record


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "version": __version__}


# -- workflows ----------------------------------------------------------------


@app.get("/dags")
def list_dags(session: Session = Depends(get_session)):
    records = session.scalars(select(DagRecord).order_by(DagRecord.created_at)).all()
    summaries = []
    for record in records:
        summary = dag_summary(record)
        last = session.scalars(
            select(RunRecord)
            .where(RunRecord.dag_id == record.dag_id)
            .order_by(RunRecord.started_at.desc())
            .limit(1)
        ).first()
        summary["last_run"] = (
            None
            if last is None
            else {
                "run_id": last.run_id,
                "status": last.status,
                "started_at": _iso(last.started_at),
            }
        )
        summaries.append(summary)
    return summaries

@app.post("/dags", status_code=201)
def create_dag(definition: DAGDefinition, session: Session = Depends(get_session)):
    if session.get(DagRecord, definition.dag_id) is not None:
        raise HTTPException(status_code=409, detail="DAG already exists")

    try:
        dag = build_dag(definition)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    session.add(
        DagRecord(
            dag_id=definition.dag_id,
            description=definition.description,
            definition=definition.model_dump(),
        )
    )
    session.commit()

    return {
        "message": "DAG created successfully",
        "dag_id": definition.dag_id,
        "task_count": len(definition.tasks),
        "execution_levels": dag.topological_levels(),
    }


@app.get("/dags/{dag_id}")
def get_dag(dag_id: str, session: Session = Depends(get_session)):
    record = _get_dag_or_404(session, dag_id)
    dag = build_dag(DAGDefinition(**record.definition))
    return {**dag_summary(record), "execution_levels": dag.topological_levels()}


@app.post("/dags/{dag_id}/pause")
def pause_dag(dag_id: str, session: Session = Depends(get_session)):
    """Stop this workflow from being triggered until it is resumed."""
    record = _get_dag_or_404(session, dag_id)
    record.is_paused = True
    session.commit()
    return {"dag_id": dag_id, "is_paused": True}


@app.post("/dags/{dag_id}/resume")
def resume_dag(dag_id: str, session: Session = Depends(get_session)):
    record = _get_dag_or_404(session, dag_id)
    record.is_paused = False
    session.commit()
    return {"dag_id": dag_id, "is_paused": False}


# -- runs ---------------------------------------------------------------------


@app.post("/dags/{dag_id}/runs", status_code=202)
async def trigger_dag(
    dag_id: str,
    response: Response,
    wait: bool = False,
    session: Session = Depends(get_session),
):
    """Start a run in the background (202). Poll GET /runs/{run_id} for progress.

    With `?wait=true` the request waits for the run to finish and returns the
    final result (201).
    """
    record = _get_dag_or_404(session, dag_id)
    if record.is_paused:
        raise HTTPException(status_code=409, detail="DAG is paused. Resume it before triggering a run.")

    run = runner.create_run(session, dag_id, record.definition)
    control = runner.launch(run.run_id, record.definition)

    if wait and control.task is not None:
        await control.task
        response.status_code = 201
        session.expire_all()
        run = session.get(RunRecord, run.run_id)
    return run_to_dict(run)



@app.post("/dags/{dag_id}/backfill", status_code=202)
async def backfill_dag(
    dag_id: str,
    request: BackfillRequest,
    session: Session = Depends(get_session),
):
    record = _get_dag_or_404(session, dag_id)

    if record.is_paused:
        raise HTTPException(status_code=409, detail="DAG is paused.")

    definition = record.definition
    schedule = definition.get("schedule")
    if not schedule:
        raise HTTPException(
            status_code=400,
            detail="DAG must have a cron schedule to support backfill.",
        )

    start = request.start_date.astimezone(timezone.utc)
    end = request.end_date.astimezone(timezone.utc)

    iterator = croniter(schedule, start - timedelta(seconds=1))
    occurrences = []

    while True:
        occurrence = iterator.get_next(datetime)
        if occurrence > end:
            break

        occurrences.append(occurrence)

        if len(occurrences) > 10000:
            raise HTTPException(
                status_code=400,
                detail="Backfill exceeds the maximum of 10000 runs.",
            )

    # One query up front for runs that already exist, instead of one failed
    # INSERT per duplicate. The unique constraint stays as the safety net.
    existing: set[datetime] = set()
    if occurrences:
        rows = session.execute(
            select(RunRecord.scheduled_for).where(
                RunRecord.dag_id == dag_id,
                RunRecord.scheduled_for >= occurrences[0],
                RunRecord.scheduled_for <= occurrences[-1],
            )
        ).scalars()
        existing = {
            ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc)
            for ts in rows
            if ts is not None
        }

    created = []
    skipped = 0

    for occurrence in occurrences:
        if occurrence in existing:
            skipped += 1
            continue
        try:
            run = runner.create_run(
                session,
                dag_id,
                definition,
                scheduled_for=occurrence,
            )
            runner.launch(run.run_id, definition)
            created.append(run_to_dict(run))
        except IntegrityError:
            session.rollback()
            skipped += 1

    return {
        "dag_id": dag_id,
        "created_count": len(created),
        "skipped_count": skipped,
        "runs": created,
    }


@app.get("/runs")
def list_runs(
    dag_id: str | None = None,
    status: str | None = None,
    session: Session = Depends(get_session),
):
    query = select(RunRecord).options(selectinload(RunRecord.tasks)).order_by(RunRecord.started_at)
    if dag_id:
        query = query.where(RunRecord.dag_id == dag_id)
    if status:
        query = query.where(RunRecord.status == status)
    return [run_to_dict(run) for run in session.scalars(query).all()]


@app.get("/runs/{run_id}")
def get_run(run_id: str, session: Session = Depends(get_session)):
    run = session.get(RunRecord, run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="Run not found")
    return run_to_dict(run)
@app.get("/runs/{run_id}/logs")
def get_run_logs(
    run_id: str,
    task_id: str | None = None,
    after_id: int = 0,
    limit: int = 500,
    session: Session = Depends(get_session),
):
    """Log lines for a run, oldest first. Pass `after_id` (the id of the last line
    you already have) to fetch only newer lines when polling."""
    if session.get(RunRecord, run_id) is None:
        raise HTTPException(status_code=404, detail="Run not found")

    query = (
        select(TaskLogRecord)
        .where(TaskLogRecord.run_id == run_id, TaskLogRecord.id > after_id)
        .order_by(TaskLogRecord.id)
        .limit(max(1, min(limit, 2000)))
    )
    if task_id:
        query = query.where(TaskLogRecord.task_id == task_id)

    return [
        {
            "id": row.id,
            "task_id": row.task_id,
            "ts": _iso(row.ts),
            "level": row.level,
            "message": row.message,
        }
        for row in session.scalars(query).all()
    ]


@app.post("/runs/{run_id}/pause")
def pause_run(run_id: str):
    """Pause a running run: tasks already running finish, no new task starts."""
    if not runner.set_paused(run_id, True):
        raise HTTPException(status_code=409, detail="Run is not active (finished, or unknown)")
    return {"run_id": run_id, "status": "paused"}


@app.post("/runs/{run_id}/resume")
def resume_run(run_id: str):
    if not runner.set_paused(run_id, False):
        raise HTTPException(status_code=409, detail="Run is not active (finished, or unknown)")
    return {"run_id": run_id, "status": "running"}

@app.get("/metrics")
def metrics(session: Session = Depends(get_session)):
    """Run counts, success rate and durations, overall and per workflow."""
    runs = session.scalars(select(RunRecord)).all()
    since = datetime.now(timezone.utc) - timedelta(hours=24)

    def aware(value: datetime | None) -> datetime | None:
        if value is not None and value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value

    per_dag: dict[str, dict[str, Any]] = {}
    failed_last_24h = 0
    for run in runs:
        entry = per_dag.setdefault(
            run.dag_id,
            {"dag_id": run.dag_id, "runs": 0, "success": 0, "failed": 0, "durations": []},
        )
        entry["runs"] += 1
        if run.status == "success":
            entry["success"] += 1
        elif run.status == "failed":
            entry["failed"] += 1

        started, finished = aware(run.started_at), aware(run.finished_at)
        if started and finished:
            entry["durations"].append((finished - started).total_seconds())
        if run.status == "failed" and finished is not None and finished >= since:
            failed_last_24h += 1

    dags = []
    for entry in per_dag.values():
        durations = entry.pop("durations")
        entry["avg_duration_seconds"] = (
            round(sum(durations) / len(durations), 3) if durations else None
        )
        entry["max_duration_seconds"] = round(max(durations), 3) if durations else None
        dags.append(entry)

    finished_runs = [r for r in runs if r.status in ("success", "failed")]
    successes = sum(1 for r in finished_runs if r.status == "success")
    return {
        "total_runs": len(runs),
        "active_runs": sum(1 for r in runs if r.status in ("running", "paused")),
        "success_rate": round(successes / len(finished_runs), 4) if finished_runs else None,
        "failed_last_24h": failed_last_24h,
        "dags": dags,
    }

# -- built-in alert receiver (for demos) ---------------------------------------

received_alerts: list[dict[str, Any]] = []


@app.post("/alerts/sink", status_code=204)
def receive_alert(payload: dict[str, Any]):
    """A ready-made webhook target: set a DAG's alert_webhook to
    http://localhost:8000/alerts/sink and its failure alerts show up in GET /alerts/sink."""
    received_alerts.append(payload)
    del received_alerts[:-50]  # keep the latest 50


@app.get("/alerts/sink")
def list_received_alerts():
    return received_alerts


# -- web console (the built React app, served by the API when present) ----------


class SPAFiles(StaticFiles):
    """Static files that fall back to index.html, so page refreshes work in the console."""

    async def get_response(self, path, scope):
        try:
            return await super().get_response(path, scope)
        except StarletteHTTPException as exc:
            if exc.status_code == 404:
                return await super().get_response("index.html", scope)
            raise


_console_dir = Path(os.getenv("PYFLOW_STATIC_DIR", "static"))
if (_console_dir / "index.html").is_file():
    app.mount("/console", SPAFiles(directory=_console_dir), name="console")

    @app.get("/", include_in_schema=False)
    def console_redirect():
        return RedirectResponse("/console/")
