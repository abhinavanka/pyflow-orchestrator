import pytest

from dataharvest.config import SourceConfig
from dataharvest.crawler import CrawlResult
from dataharvest.db import make_engine, make_session_factory, utcnow
from dataharvest.store import recent_changes, save_crawl

SOURCE = SourceConfig(
    name="shop",
    start_url="https://shop.test/",
    item_selector="div",
    fields={"name": {"selector": "a"}, "price": {"selector": "span"}, "url": {"selector": "a"}},
    key_field="url",
)


@pytest.fixture
def session():
    factory = make_session_factory(make_engine("sqlite://"))
    with factory() as s:
        yield s


def result_with(items, errors=None, pages=1):
    return CrawlResult("shop", items=items, pages_fetched=pages, bytes_downloaded=100, errors=errors or [])


def item(key, price, name=None):
    return {"url": key, "name": name or key.upper(), "price": price}


def test_first_run_becomes_the_baseline(session):
    summary = save_crawl(session, SOURCE, result_with([item("a", "10"), item("b", "20")]), utcnow())

    assert summary.status == "success"
    assert summary.first_run
    assert summary.changes == []
    assert summary.item_count == 2


def test_second_run_records_changes(session):
    save_crawl(session, SOURCE, result_with([item("a", "10"), item("b", "20")]), utcnow())
    summary = save_crawl(
        session, SOURCE, result_with([item("a", "12"), item("c", "30")]), utcnow()
    )

    assert not summary.first_run
    assert summary.count("changed") == 1
    assert summary.count("new") == 1
    assert summary.count("removed") == 1

    stored = recent_changes(session, "shop")
    assert len(stored) == 3
    price_change = next(c for c in stored if c.change_type == "changed")
    assert (price_change.field, price_change.old_value, price_change.new_value) == ("price", "10", "12")


def test_failed_crawl_is_not_used_as_a_baseline(session):
    save_crawl(session, SOURCE, result_with([item("a", "10")]), utcnow())

    failed = save_crawl(session, SOURCE, result_with([], errors=["boom"], pages=0), utcnow())
    assert failed.status == "failed"
    assert failed.errors == ["boom"]

    # The next good crawl is compared with the last SUCCESSFUL run, not the failed one.
    summary = save_crawl(session, SOURCE, result_with([item("a", "11")]), utcnow())
    assert summary.count("changed") == 1
    assert summary.count("removed") == 0


def test_empty_crawl_is_failed_and_warns_about_layout(session):
    save_crawl(session, SOURCE, result_with([item("a", "10")]), utcnow())
    summary = save_crawl(session, SOURCE, result_with([], pages=1), utcnow())

    assert summary.status == "failed"
    assert any("selector matched nothing" in w for w in summary.warnings)
    assert summary.changes == []  # items did not "disappear": we just could not read the page


def test_sources_do_not_mix(session):
    other = SOURCE.model_copy(update={"name": "other_shop"})
    save_crawl(session, SOURCE, result_with([item("a", "10")]), utcnow())

    summary = save_crawl(session, other, result_with([item("a", "99")]), utcnow())
    assert summary.first_run


def test_broken_selector_is_failed_and_not_a_baseline(session):
    save_crawl(session, SOURCE, result_with([item("a", "10"), item("b", "20")]), utcnow())

    broken = [item("a", None), item("b", None)]  # page loads, but the price selector finds nothing
    summary = save_crawl(session, SOURCE, result_with(broken), utcnow())

    assert summary.status == "failed"
    assert summary.changes == []
    assert any("'price'" in w for w in summary.warnings)

    # After the selector is fixed, the comparison is against the last GOOD run.
    fixed = save_crawl(session, SOURCE, result_with([item("a", "10"), item("b", "25")]), utcnow())
    assert fixed.status == "success"
    assert fixed.count("changed") == 1
