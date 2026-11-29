
import asyncio

import pytest
from sqlalchemy import select, func
from sqlalchemy.orm import sessionmaker

from pyflow import db, scheduler, runner
from pyflow.db import DagRecord, RunRecord


@pytest.fixture
def scheduler_setup(engine, monkeypatch):
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    monkeypatch.setattr(db, "get_session_factory", lambda: factory)

    # Make every cron expression match during these tests.
    monkeypatch.setattr(scheduler.croniter, "match", lambda *args, **kwargs: True)

    # Prevent actual DAG execution.
    monkeypatch.setattr(runner, "launch", lambda *args, **kwargs: None)

    # Stop the scheduler after one polling cycle.
    async def stop_after_one_cycle(*args, **kwargs):
        raise asyncio.CancelledError

    monkeypatch.setattr(scheduler.asyncio, "sleep", stop_after_one_cycle)

    definition = {
        "tasks": [
            {"task_id": "task1"}
        ]
    }

    with factory() as session:
        session.add(
            DagRecord(
                dag_id="test_dag",
                description="Scheduler test",
                definition={**definition, "schedule": "* * * * *"},
                is_paused=False,
            )
        )
        session.commit()

    return factory



def test_scheduler_triggers_scheduled_dag(scheduler_setup):
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(scheduler.scheduler_loop())

    with scheduler_setup() as session:
        runs = session.scalars(select(RunRecord)).all()

    assert len(runs) == 1
    assert runs[0].dag_id == "test_dag"
    assert runs[0].scheduled_for is not None


def test_scheduler_skips_paused_dag(scheduler_setup):
    with scheduler_setup() as session:
        dag = session.get(DagRecord, "test_dag")
        dag.is_paused = True
        session.commit()

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(scheduler.scheduler_loop())

    with scheduler_setup() as session:
        count = session.scalar(select(func.count()).select_from(RunRecord))

    assert count == 0


def test_scheduler_does_not_duplicate_scheduled_runs(scheduler_setup):
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(scheduler.scheduler_loop())

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(scheduler.scheduler_loop())

    with scheduler_setup() as session:
        runs = session.scalars(select(RunRecord)).all()

    assert len(runs) == 1
