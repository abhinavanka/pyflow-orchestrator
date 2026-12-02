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
from dataharvest.validation import Rejected, process


@dataclass
class RunSummary:
    run_id: int
    status: str
    item_count: int
    first_run: bool = False
    changes: list[Change] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    rejected: list[Rejected] = field(default_factory=list)
    duplicates: int = 0
    anomalies: list[str] = field(default_factory=list)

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

    # Layout checks look at the RAW extracted items: they ask "can we still read the page?".
    extracted = set(source.fields)
    warnings = layout_warnings(result.items, previous, result.pages_fetched, extracted)
    layout_broken = bool(broken_fields(result.items, previous, extracted))

    # Then clean, validate, enrich and de-duplicate.
    processed = process(result.items, source, previous)
    if result.items and not processed.items:
        warnings.append(f"All {len(result.items)} items were rejected by validation.")

    # A crawl that errored, found nothing usable, or lost a field to a broken selector is
    # recorded (so you can see it) but never used as a baseline and never produces "changes".
    failed = (not result.success) or not processed.items or layout_broken
    run = CrawlRunRecord(
        source=source.name,
        started_at=started_at,
        finished_at=utcnow(),
        status="failed" if failed else "success",
        pages_fetched=result.pages_fetched,
        bytes_downloaded=result.bytes_downloaded,
        items_count=len(processed.items),
        errors=list(result.errors),
        warnings=warnings,
        rejected_count=len(processed.rejected),
        duplicate_count=processed.duplicates,
        anomalies=processed.anomalies,
        rejections=[{"key": r.key, "reasons": r.reasons} for r in processed.rejected[:20]],
    )
    session.add(run)
    session.flush()  # gives the run its id

    summary = RunSummary(
        run_id=run.id,
        status=run.status,
        item_count=len(processed.items),
        warnings=warnings,
        errors=list(result.errors),
        rejected=processed.rejected,
        duplicates=processed.duplicates,
        anomalies=processed.anomalies,
    )

    if not failed:
        for item in processed.items:
            key = item.get(source.key_field)
            session.add(ItemRecord(run_id=run.id, item_key=str(key), data=item))

        if previous is None:
            summary.first_run = True  # nothing to compare with yet: this run is the baseline
        else:
            summary.changes = detect_changes(previous, processed.items, source.key_field)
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
