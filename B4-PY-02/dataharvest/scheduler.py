"""Background crawl tasks and periodic scheduling."""

from __future__ import annotations

import os
from pathlib import Path

import yaml
from celery import Celery

from dataharvest.config import load_source
from dataharvest.locking import source_lock
from dataharvest.crawler import crawl
from dataharvest.db import make_engine, make_session_factory, utcnow
from dataharvest.store import save_crawl

ROOT = Path(__file__).resolve().parent.parent

REDIS_URL = os.environ.get(
    "DATAHARVEST_REDIS_URL",
    "redis://127.0.0.1:6380/0",
)

app = Celery(
    "dataharvest",
    broker=REDIS_URL,
    backend=REDIS_URL,
)

app.conf.update(
    task_serializer="json",
    result_serializer="json",
    accept_content=["json"],
    timezone="UTC",
    enable_utc=True,
    broker_connection_retry_on_startup=True,
    result_expires=3600,
    worker_prefetch_multiplier=1,
)


def load_schedule(path):
    config = yaml.safe_load(
        Path(path).read_text(encoding="utf-8")
    ) or {}

    schedule = {}

    for name, job in config.get("jobs", {}).items():
        interval = float(job["interval_seconds"])

        if not 0 < interval < float("inf"):
            raise ValueError("Schedule interval must be positive and finite")

        schedule[name] = {
            "task": "dataharvest.crawl_source",
            "schedule": interval,
            "args": (job["source"],),
        }

    return schedule


def execute_crawl(source_file):
    path = Path(source_file)

    if not path.is_absolute():
        path = ROOT / path

    source = load_source(path)
    started = utcnow()

    engine = make_engine()

    try:
        factory = make_session_factory(engine)
        result = crawl(source)

        with factory() as session:
            summary = save_crawl(
                session, source, result, started
            )

        return {
            "run_id": summary.run_id,
            "source": source.name,
            "status": summary.status,
            "items": summary.item_count,
            "errors": summary.errors,
        }

    finally:
        engine.dispose()



@app.task(name="dataharvest.crawl_source")
def crawl_source(source_file):
    path = Path(source_file)

    if not path.is_absolute():
        path = ROOT / path

    source = load_source(path)

    with source_lock(REDIS_URL, source.name) as acquired:
        if not acquired:
            return {
                "source": source.name,
                "status": "skipped",
                "reason": "crawl already running",
            }

        return execute_crawl(source_file)


schedule_file = Path(
    os.environ.get(
        "DATAHARVEST_SCHEDULE_FILE",
        str(ROOT / "schedules.yaml"),
    )
)

if schedule_file.exists():
    app.conf.beat_schedule = load_schedule(schedule_file)
