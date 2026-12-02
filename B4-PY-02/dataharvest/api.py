"""REST API: serve the crawled data with login keys, paging, filters and downloads.

Run it with:   python -m uvicorn dataharvest.api:app --port 8001
Interactive docs: http://localhost:8001/docs

Login: send your key in the X-API-Key header. Keys come from the DATAHARVEST_API_KEYS
environment variable (comma separated). If it is not set, a development key is used.
"""

from __future__ import annotations

import csv
import io
import json
import logging
import math
import os
import re
import secrets
from datetime import datetime, timezone
from functools import lru_cache
from typing import Any, Iterator

from fastapi import Depends, FastAPI, HTTPException, Query, Request, Response, Security
from fastapi.security import APIKeyHeader
from sqlalchemy import select
from sqlalchemy.orm import Session

from dataharvest import __version__
from dataharvest.db import (
    ChangeRecord,
    CrawlRunRecord,
    ItemRecord,
    make_engine,
    make_session_factory,
)

log = logging.getLogger("dataharvest.api")

DEV_KEY = "dev-key-change-me"
OPERATORS = ("gte", "lte", "gt", "lt", "eq", "ne", "contains")
# Query parameters with a special meaning; everything else is treated as a field filter.
RESERVED = {"page", "page_size", "sort", "q", "format", "change_type", "limit", "status", "source"}

app = FastAPI(
    title="DataHarvest API",
    description=(
        "Serves crawled, validated data. Send your key in the `X-API-Key` header "
        "(use the Authorize button below). Filter any field with `field__gte=10`, "
        "`field__lte=50`, `field__contains=text`, `field__eq=value` or `field__ne=value`."
    ),
    version=__version__,
)

api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)


# -- security -----------------------------------------------------------------------


_warned_about_dev_key = False


def valid_keys() -> set[str]:
    global _warned_about_dev_key
    raw = os.environ.get("DATAHARVEST_API_KEYS", "")
    keys = {key.strip() for key in raw.split(",") if key.strip()}
    if not keys:
        if not _warned_about_dev_key:
            log.warning("DATAHARVEST_API_KEYS is not set: using the development key.")
            _warned_about_dev_key = True
        return {DEV_KEY}
    return keys


def require_api_key(key: str | None = Security(api_key_header)) -> None:
    allowed = valid_keys()
    if not key or not any(secrets.compare_digest(key.encode(), good.encode()) for good in allowed):
        raise HTTPException(
            status_code=401,
            detail="Missing or invalid API key. Send it in the X-API-Key header.",
            headers={"WWW-Authenticate": "ApiKey"},
        )


# -- database -----------------------------------------------------------------------


@lru_cache
def _session_factory():
    return make_session_factory(make_engine())


def get_session() -> Iterator[Session]:
    with _session_factory()() as session:
        yield session


def iso(value: datetime | None) -> str | None:
    if value is None:
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat()


def source_exists(session: Session, source: str) -> bool:
    return session.scalars(
        select(CrawlRunRecord.id).where(CrawlRunRecord.source == source).limit(1)
    ).first() is not None


def latest_success(session: Session, source: str) -> CrawlRunRecord | None:
    return session.scalars(
        select(CrawlRunRecord)
        .where(CrawlRunRecord.source == source, CrawlRunRecord.status == "success")
        .order_by(CrawlRunRecord.id.desc())
        .limit(1)
    ).first()


def public(item: dict[str, Any]) -> dict[str, Any]:
    """Hide internal fields (those starting with an underscore, like _hash)."""
    return {key: value for key, value in item.items() if not key.startswith("_")}


# -- filtering, searching, sorting ----------------------------------------------------


def parse_filters(request: Request) -> list[tuple[str, str, str]]:
    filters = []
    for key, value in request.query_params.multi_items():
        if key in RESERVED:
            continue
        field, separator, operator = key.partition("__")
        operator = operator if separator else "eq"
        if operator not in OPERATORS:
            raise HTTPException(
                status_code=422,
                detail=f"Unknown filter '{key}'. Use field__ followed by one of: {', '.join(OPERATORS)}.",
            )
        filters.append((field, operator, value))
    return filters


def matches(item: dict[str, Any], field: str, operator: str, value: str) -> bool:
    actual = item.get(field)
    if actual is None:
        return operator == "ne"

    if isinstance(actual, (int, float)) and not isinstance(actual, bool) and operator != "contains":
        try:
            wanted: Any = float(value)
        except ValueError:
            raise HTTPException(
                status_code=422, detail=f"Filter on '{field}' needs a number, got '{value}'."
            )
        actual = float(actual)
    else:
        actual, wanted = str(actual).lower(), value.lower()

    if operator == "eq":
        return actual == wanted
    if operator == "ne":
        return actual != wanted
    if operator == "gte":
        return actual >= wanted
    if operator == "lte":
        return actual <= wanted
    if operator == "gt":
        return actual > wanted
    if operator == "lt":
        return actual < wanted
    return wanted in actual  # contains


def sort_items(items: list[dict[str, Any]], sort: str | None) -> list[dict[str, Any]]:
    if not sort:
        return items
    descending = sort.startswith("-")
    field = sort.lstrip("-")
    present = [item for item in items if item.get(field) is not None]
    missing = [item for item in items if item.get(field) is None]  # always listed last
    try:
        present.sort(
            key=lambda item: item[field].lower() if isinstance(item[field], str) else item[field],
            reverse=descending,
        )
    except TypeError:
        raise HTTPException(status_code=422, detail=f"Cannot sort by '{field}': mixed value types.")
    return present + missing


def select_items(
    session: Session, request: Request, source: str, q: str | None, sort: str | None
) -> tuple[CrawlRunRecord, list[dict[str, Any]]]:
    """Items of the latest successful crawl, after search, filters and sorting."""
    run = latest_success(session, source)
    if run is None:
        if source_exists(session, source):
            raise HTTPException(status_code=404, detail="This source has no successful crawl yet.")
        raise HTTPException(status_code=404, detail="Unknown source.")

    rows = session.scalars(
        select(ItemRecord).where(ItemRecord.run_id == run.id).order_by(ItemRecord.id)
    ).all()
    items = [public(row.data) for row in rows]

    for field, operator, value in parse_filters(request):
        items = [item for item in items if matches(item, field, operator, value)]
    if q:
        needle = q.lower()
        items = [
            item
            for item in items
            if any(isinstance(v, str) and needle in v.lower() for v in item.values())
        ]
    return run, sort_items(items, sort)


# -- endpoints ----------------------------------------------------------------------


@app.get("/health", tags=["status"])
def health() -> dict[str, str]:
    """Open to everyone: is the API up?"""
    return {"status": "ok", "version": __version__}


@app.get("/sources", dependencies=[Depends(require_api_key)], tags=["data"])
def list_sources(session: Session = Depends(get_session)):
    """Every crawled source, with its latest run and latest successful crawl."""
    names = session.scalars(
        select(CrawlRunRecord.source).distinct().order_by(CrawlRunRecord.source)
    ).all()
    result = []
    for name in names:
        last = session.scalars(
            select(CrawlRunRecord)
            .where(CrawlRunRecord.source == name)
            .order_by(CrawlRunRecord.id.desc())
            .limit(1)
        ).first()
        good = latest_success(session, name)
        result.append(
            {
                "source": name,
                "last_run": {
                    "run_id": last.id,
                    "status": last.status,
                    "finished_at": iso(last.finished_at),
                },
                "last_success": None
                if good is None
                else {"run_id": good.id, "items": good.items_count, "finished_at": iso(good.finished_at)},
            }
        )
    return result


@app.get("/sources/{source}/items", dependencies=[Depends(require_api_key)], tags=["data"])
def get_items(
    source: str,
    request: Request,
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=100),
    sort: str | None = Query(None, description="Field name; prefix with - for descending, e.g. -price"),
    q: str | None = Query(None, description="Text search across all text fields"),
    session: Session = Depends(get_session),
):
    """One page of the latest crawl. Add filters like `price__gte=10&price__lte=50`."""
    run, items = select_items(session, request, source, q, sort)
    total = len(items)
    start = (page - 1) * page_size
    return {
        "source": source,
        "run_id": run.id,
        "crawled_at": iso(run.finished_at),
        "total": total,
        "page": page,
        "page_size": page_size,
        "pages": max(1, math.ceil(total / page_size)),
        "items": items[start : start + page_size],
    }


@app.get("/sources/{source}/export", dependencies=[Depends(require_api_key)], tags=["data"])
def export_items(
    source: str,
    request: Request,
    fmt: str = Query("json", alias="format", pattern="^(json|csv)$"),
    sort: str | None = None,
    q: str | None = None,
    session: Session = Depends(get_session),
):
    """Download every matching item (same filters as /items) as a JSON or CSV file."""
    run, items = select_items(session, request, source, q, sort)
    safe_name = re.sub(r"[^A-Za-z0-9_.-]", "_", source)
    headers = {"Content-Disposition": f'attachment; filename="{safe_name}_run{run.id}.{fmt}"'}

    if fmt == "json":
        return Response(json.dumps(items, indent=2), media_type="application/json", headers=headers)

    columns: list[str] = []
    for item in items:
        for key in item:
            if key not in columns:
                columns.append(key)
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=columns, extrasaction="ignore")
    writer.writeheader()
    writer.writerows(items)
    # The leading byte-order mark makes Excel read currency symbols correctly.
    return Response(
        chr(0xFEFF) + buffer.getvalue(), media_type="text/csv; charset=utf-8", headers=headers
    )


@app.get("/sources/{source}/changes", dependencies=[Depends(require_api_key)], tags=["data"])
def get_changes(
    source: str,
    change_type: str | None = Query(None, pattern="^(new|removed|changed)$"),
    limit: int = Query(50, ge=1, le=500),
    session: Session = Depends(get_session),
):
    """Newest first: what changed between crawls (new, removed or changed items)."""
    if not source_exists(session, source):
        raise HTTPException(status_code=404, detail="Unknown source.")
    query = select(ChangeRecord).where(ChangeRecord.source == source)
    if change_type:
        query = query.where(ChangeRecord.change_type == change_type)
    rows = session.scalars(query.order_by(ChangeRecord.id.desc()).limit(limit)).all()
    return [
        {
            "run_id": row.run_id,
            "item_key": row.item_key,
            "change_type": row.change_type,
            "field": row.field,
            "old_value": row.old_value,
            "new_value": row.new_value,
            "detected_at": iso(row.detected_at),
        }
        for row in rows
    ]


def run_to_dict(run: CrawlRunRecord, detail: bool = False) -> dict[str, Any]:
    data = {
        "run_id": run.id,
        "source": run.source,
        "status": run.status,
        "started_at": iso(run.started_at),
        "finished_at": iso(run.finished_at),
        "pages_fetched": run.pages_fetched,
        "bytes_downloaded": run.bytes_downloaded,
        "items": run.items_count,
        "rejected": run.rejected_count,
        "duplicates": run.duplicate_count,
    }
    if detail:
        data.update(
            errors=run.errors, warnings=run.warnings, anomalies=run.anomalies, rejections=run.rejections
        )
    return data


@app.get("/runs", dependencies=[Depends(require_api_key)], tags=["runs"])
def list_runs(
    source: str | None = None,
    status: str | None = Query(None, pattern="^(success|failed)$"),
    limit: int = Query(20, ge=1, le=200),
    session: Session = Depends(get_session),
):
    """Crawl history, newest first."""
    query = select(CrawlRunRecord)
    if source:
        query = query.where(CrawlRunRecord.source == source)
    if status:
        query = query.where(CrawlRunRecord.status == status)
    runs = session.scalars(query.order_by(CrawlRunRecord.id.desc()).limit(limit)).all()
    return [run_to_dict(run) for run in runs]


@app.get("/runs/{run_id}", dependencies=[Depends(require_api_key)], tags=["runs"])
def get_run(run_id: int, session: Session = Depends(get_session)):
    """One crawl with its warnings, anomalies and rejected items."""
    run = session.get(CrawlRunRecord, run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="Run not found.")
    return run_to_dict(run, detail=True)

# Admin dashboard
from dataharvest.admin import register_admin

register_admin(app, get_session, require_api_key)
