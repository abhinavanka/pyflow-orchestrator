
"""Cron-based scheduler for PyFlow DAGs."""

import asyncio
import logging
from datetime import datetime, timezone

from croniter import croniter
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from pyflow import db, runner
from pyflow.db import DagRecord

logger = logging.getLogger(__name__)

POLL_INTERVAL = 5


async def scheduler_loop() -> None:
    """Check every few seconds for DAGs scheduled for the current minute."""

    while True:
        now = datetime.now(timezone.utc).replace(second=0, microsecond=0)

        with db.get_session_factory()() as session:
            dags = session.scalars(
                select(DagRecord).where(DagRecord.is_paused.is_(False))
            ).all()

            for dag in dags:
                schedule = dag.definition.get("schedule")

                if not schedule:
                    continue

                if not croniter.match(schedule, now):
                    continue

                try:
                    run = runner.create_run(
                        session,
                        dag.dag_id,
                        dag.definition,
                        scheduled_for=now,
                    )
                    runner.launch(run.run_id, dag.definition)

                    logger.info(
                        "Scheduled DAG '%s' for %s",
                        dag.dag_id,
                        now.isoformat(),
                    )

                except IntegrityError:
                    session.rollback()
                    logger.debug(
                        "DAG '%s' already scheduled for %s",
                        dag.dag_id,
                        now.isoformat(),
                    )

                except Exception:
                    session.rollback()
                    logger.exception(
                        "Could not schedule DAG '%s'",
                        dag.dag_id,
                    )

        await asyncio.sleep(POLL_INTERVAL)


def start_scheduler() -> asyncio.Task:
    """Start the scheduler as a background asyncio task."""
    return asyncio.create_task(scheduler_loop())


async def stop_scheduler(task: asyncio.Task) -> None:
    """Stop the scheduler cleanly."""
    task.cancel()

    try:
        await task
    except asyncio.CancelledError:
        pass
