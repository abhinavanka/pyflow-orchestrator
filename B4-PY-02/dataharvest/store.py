"""Save a crawl to the database and compare it with the previous successful crawl."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime

from sqlalchemy import select
from sqlalchemy.orm import Session

from dataharvest.changes import Change, broken_fields, detect_changes, layout_warnings
from dataharvest.config import SourceConfig
from dataharvest.crawler import CrawlResult
from dataharvest.db import ChangeRecord, CrawlRunRecord, ItemRecord, utcnow


@dataclass
class RunSummary:
    run_id: int
    status: str
    item_count: int
    first_run: bool = False
    changes: list[Change] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)

    def count(self, change_type: str) -> int:
        return sum(1 for change in self.changes if change.change_type == change_type)


def previous_items(session: Session, source_name: str) -> list[dict] | None:
    """Items of the latest successful run of this source, or None if there is none."""
    last = session.scalars(
        select(CrawlRunRecord)
        .where(CrawlRunRecord.source == source_name, CrawlRunRecord.status == "success")
        .order_by(CrawlRunRecord.id.desc())
        .limit(1)
    ).first()
    if last is None:
        return None
    rows = session.scalars(select(ItemRecord).where(ItemRecord.run_id == last.id)).all()
    return [row.data for row in rows]


def save_crawl(
    session: Session, source: SourceConfig, result: CrawlResult, started_at: datetime
) -> RunSummary:
    previous = previous_items(session, source.name)
    warnings = layout_warnings(result.items, previous, result.pages_fetched)

    # A crawl that errored, found nothing, or lost a field to a broken selector is recorded
    # (so you can see it) but never used as a baseline and never produces "changes".
    failed = (
        (not result.success)
        or not result.items
        or bool(broken_fields(result.items, previous))
    )
    run = CrawlRunRecord(
        source=source.name,
        started_at=started_at,
        finished_at=utcnow(),
        status="failed" if failed else "success",
        pages_fetched=result.pages_fetched,
        bytes_downloaded=result.bytes_downloaded,
        items_count=len(result.items),
        errors=list(result.errors),
        warnings=warnings,
    )
    session.add(run)
    session.flush()  # gives the run its id

    summary = RunSummary(
        run_id=run.id,
        status=run.status,
        item_count=len(result.items),
        warnings=warnings,
        errors=list(result.errors),
    )

    if not failed:
        for item in result.items:
            key = item.get(source.key_field)
            session.add(ItemRecord(run_id=run.id, item_key=str(key), data=item))

        if previous is None:
            summary.first_run = True  # nothing to compare with yet: this run is the baseline
        else:
            summary.changes = detect_changes(previous, result.items, source.key_field)
            for change in summary.changes:
                session.add(
                    ChangeRecord(
                        run_id=run.id,
                        source=source.name,
                        item_key=change.item_key,
                        change_type=change.change_type,
                        field=change.field,
                        old_value=change.old_value,
                        new_value=change.new_value,
                    )
                )

    session.commit()
    return summary


def recent_changes(session: Session, source_name: str, limit: int = 20) -> list[ChangeRecord]:
    return list(
        session.scalars(
            select(ChangeRecord)
            .where(ChangeRecord.source == source_name)
            .order_by(ChangeRecord.id.desc())
            .limit(limit)
        ).all()
    )
