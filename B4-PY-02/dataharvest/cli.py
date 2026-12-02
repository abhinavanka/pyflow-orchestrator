"""Command line: crawl a source, store the result, show what changed.

  python -m dataharvest.cli crawl sources/books.yaml
  python -m dataharvest.cli changes books_demo
  python -m dataharvest.cli runs
"""

from __future__ import annotations

import argparse
import sys

from sqlalchemy import select

from dataharvest.config import load_source
from dataharvest.crawler import crawl
from dataharvest.db import CrawlRunRecord, make_engine, make_session_factory, utcnow
from dataharvest.store import recent_changes, save_crawl


def cmd_crawl(args: argparse.Namespace) -> int:
    source = load_source(args.source_file)
    session_factory = make_session_factory(make_engine())

    started = utcnow()
    result = crawl(source)
    with session_factory() as session:
        summary = save_crawl(session, source, result, started)

    print(f"Run {summary.run_id} of '{source.name}': {summary.status}")
    print(f"  {summary.item_count} items | {result.pages_fetched} pages | {result.bytes_downloaded} bytes")
    if summary.first_run:
        print("  First successful run: saved as the baseline. Crawl again later to see changes.")
    elif summary.status == "success":
        print(
            f"  Changes since last run: {summary.count('new')} new, "
            f"{summary.count('changed')} changed, {summary.count('removed')} removed"
        )
        for change in summary.changes[:15]:
            if change.change_type == "changed":
                print(f"    CHANGED {change.item_key}: {change.field} {change.old_value} -> {change.new_value}")
            else:
                print(f"    {change.change_type.upper()} {change.item_key}")
        if len(summary.changes) > 15:
            print(f"    ... and {len(summary.changes) - 15} more (see the 'changes' command)")
    print(
        f"  Validation: {summary.item_count} valid, {len(summary.rejected)} rejected, "
        f"{summary.duplicates} duplicates removed"
    )
    for rejected in summary.rejected[:5]:
        print(f"    REJECTED {rejected.key}: {'; '.join(rejected.reasons)}")
    for anomaly in summary.anomalies:
        print("  ANOMALY:", anomaly)
    for warning in summary.warnings:
        print("  WARNING:", warning)
    for error in summary.errors:
        print("  ERROR:", error)
    return 0 if summary.status == "success" else 1


def cmd_changes(args: argparse.Namespace) -> int:
    session_factory = make_session_factory(make_engine())
    with session_factory() as session:
        rows = recent_changes(session, args.source_name, args.limit)
    if not rows:
        print("No changes recorded yet.")
        return 0
    for row in rows:
        if row.change_type == "changed":
            print(f"run {row.run_id}  CHANGED {row.item_key}: {row.field} {row.old_value} -> {row.new_value}")
        else:
            print(f"run {row.run_id}  {row.change_type.upper()} {row.item_key}")
    return 0


def cmd_runs(args: argparse.Namespace) -> int:
    session_factory = make_session_factory(make_engine())
    with session_factory() as session:
        runs = session.scalars(select(CrawlRunRecord).order_by(CrawlRunRecord.id.desc()).limit(20)).all()
    if not runs:
        print("No runs yet.")
        return 0
    for run in runs:
        print(
            f"run {run.id:<4} {run.source:<20} {run.status:<8} "
            f"{run.items_count:>4} items  {run.pages_fetched} pages  {run.bytes_downloaded} bytes"
        )
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="dataharvest", description="DataHarvest crawler")
    sub = parser.add_subparsers(dest="command", required=True)

    p_crawl = sub.add_parser("crawl", help="crawl a source and store the result")
    p_crawl.add_argument("source_file")
    p_crawl.set_defaults(func=cmd_crawl)

    p_changes = sub.add_parser("changes", help="show recent changes of a source")
    p_changes.add_argument("source_name")
    p_changes.add_argument("--limit", type=int, default=20)
    p_changes.set_defaults(func=cmd_changes)

    p_runs = sub.add_parser("runs", help="list recent crawl runs")
    p_runs.set_defaults(func=cmd_runs)

    args = parser.parse_args(sys.argv[1:] if argv is None else argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
