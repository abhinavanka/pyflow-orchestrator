import pytest

from dataharvest.scheduler import app, load_schedule, crawl_source
from dataharvest.crawler import CrawlResult


def test_schedule_loading(tmp_path):
    path = tmp_path / "schedule.yaml"
    path.write_text(
        "jobs:\n"
        "  books:\n"
        "    source: sources/books.yaml\n"
        "    interval_seconds: 300\n",
        encoding="utf-8",
    )

    schedule = load_schedule(path)

    assert schedule["books"]["schedule"] == 300
    assert schedule["books"]["task"] == "dataharvest.crawl_source"
    assert schedule["books"]["args"] == ("sources/books.yaml",)


def test_invalid_interval(tmp_path):
    path = tmp_path / "schedule.yaml"
    path.write_text(
        "jobs:\n"
        "  books:\n"
        "    source: sources/books.yaml\n"
        "    interval_seconds: 0\n",
        encoding="utf-8",
    )

    with pytest.raises(ValueError):
        load_schedule(path)


def test_empty_schedule(tmp_path):
    path = tmp_path / "schedule.yaml"
    path.write_text("", encoding="utf-8")

    assert load_schedule(path) == {}


def test_task_registered():
    assert "dataharvest.crawl_source" in app.tasks


def test_background_crawl(tmp_path, monkeypatch):
    from contextlib import nullcontext

    monkeypatch.setattr(
        "dataharvest.scheduler.source_lock",
        lambda *args, **kwargs: nullcontext(True),
    )

    monkeypatch.setenv(
        "DATABASE_URL",
        "sqlite:///" + (tmp_path / "test.db").as_posix(),
    )

    monkeypatch.setattr(
        "dataharvest.scheduler.crawl",
        lambda source: CrawlResult(
            source.name,
            items=[],
            pages_fetched=0,
            errors=["Simulated crawl failure"],
        ),
    )

    result = crawl_source.run("sources/books.yaml")

    assert result["run_id"] == 1
    assert result["status"] == "failed"
    assert result["source"] == "books_demo"


def test_overlapping_crawl_skipped(monkeypatch):
    from contextlib import nullcontext

    monkeypatch.setattr(
        "dataharvest.scheduler.source_lock",
        lambda *args, **kwargs: nullcontext(False),
    )

    def unexpected_crawl(*args):
        pytest.fail("Overlapping crawl should not execute")

    monkeypatch.setattr(
        "dataharvest.scheduler.execute_crawl",
        unexpected_crawl,
    )

    result = crawl_source.run("sources/books.yaml")

    assert result["status"] == "skipped"
    assert result["reason"] == "crawl already running"


def test_lock_allows_crawl(monkeypatch):
    from contextlib import nullcontext

    monkeypatch.setattr(
        "dataharvest.scheduler.source_lock",
        lambda *args, **kwargs: nullcontext(True),
    )

    monkeypatch.setattr(
        "dataharvest.scheduler.execute_crawl",
        lambda source: {"status": "success"},
    )

    result = crawl_source.run("sources/books.yaml")

    assert result["status"] == "success"
