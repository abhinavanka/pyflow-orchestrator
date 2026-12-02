import pytest

from dataharvest.config import SourceConfig
from dataharvest.crawler import CrawlResult
from dataharvest.db import make_engine, make_session_factory, utcnow
from dataharvest.store import recent_changes, save_crawl
from dataharvest.validation import (
    build_schema,
    dedupe,
    detect_currency,
    find_anomalies,
    parse_number,
    process,
    validate_item,
)

SOURCE = SourceConfig(
    name="typed_shop",
    start_url="https://shop.test/",
    item_selector="div",
    key_field="url",
    fields={
        "name": {"selector": "a", "required": True},
        "price": {"selector": "span", "type": "price", "required": True},
        "stock": {"selector": "em", "type": "number"},
        "url": {"selector": "a", "type": "url"},
    },
)


def raw(url="https://shop.test/a", name="Thing", price="$10.00", stock=None):
    return {"url": url, "name": name, "price": price, "stock": stock}


def test_parse_number():
    assert parse_number("$900.00") == 900.0
    assert parse_number("\u00a31,234.50") == 1234.5
    assert parse_number(" 42 ") == 42.0
    assert parse_number("abc") is None
    assert parse_number(None) is None


def test_detect_currency():
    assert detect_currency("\u00a351.77") == "GBP"
    assert detect_currency("$9") == "USD"
    assert detect_currency("\u20ac5") == "EUR"
    assert detect_currency("12 inr") == "INR"
    assert detect_currency("12") is None


def test_valid_item_is_cleaned_and_enriched():
    clean, reasons = validate_item(raw(price="\u00a31,299.99"), SOURCE, build_schema(SOURCE))

    assert reasons == []
    assert clean["price"] == 1299.99
    assert clean["price_currency"] == "GBP"
    assert clean["stock"] is None
    assert len(clean["_hash"]) == 16


def test_hash_changes_when_content_changes():
    schema = build_schema(SOURCE)
    first, _ = validate_item(raw(price="$10"), SOURCE, schema)
    same, _ = validate_item(raw(price="$10"), SOURCE, schema)
    other, _ = validate_item(raw(price="$11"), SOURCE, schema)

    assert first["_hash"] == same["_hash"]
    assert first["_hash"] != other["_hash"]


def test_missing_required_field_is_rejected():
    clean, reasons = validate_item(raw(price=None), SOURCE, build_schema(SOURCE))

    assert clean is None
    assert any(r.startswith("price") for r in reasons)


def test_unparseable_price_is_rejected():
    clean, reasons = validate_item(raw(price="call us"), SOURCE, build_schema(SOURCE))

    assert clean is None
    assert any(r.startswith("price") for r in reasons)


def test_negative_price_is_rejected():
    clean, reasons = validate_item(raw(price="-5"), SOURCE, build_schema(SOURCE))
    assert clean is None


def test_bad_url_is_rejected():
    clean, reasons = validate_item(raw(url="not-a-url"), SOURCE, build_schema(SOURCE))

    assert clean is None
    assert any(r.startswith("url") for r in reasons)


def test_dedupe_keeps_first_and_counts_the_rest():
    items = [{"url": "a", "v": 1}, {"url": "b", "v": 2}, {"url": "a", "v": 3}]
    unique, duplicates = dedupe(items, "url")

    assert [i["v"] for i in unique] == [1, 2]
    assert duplicates == 1


def test_process_reports_valid_rejected_and_duplicates():
    items = [
        raw(url="https://shop.test/a"),
        raw(url="https://shop.test/a"),  # duplicate
        raw(url="https://shop.test/b", price="oops"),  # rejected
        raw(url="https://shop.test/c", price="$20"),
    ]
    result = process(items, SOURCE)

    assert [i["url"] for i in result.items] == ["https://shop.test/a", "https://shop.test/c"]
    assert result.duplicates == 1
    assert len(result.rejected) == 1
    assert result.rejected[0].key == "https://shop.test/b"


def clean_items(prices):
    return [
        {"url": f"https://shop.test/{i}", "name": f"N{i}", "price": float(p)}
        for i, p in enumerate(prices)
    ]


def test_flags_in_run_outlier():
    items = clean_items([10, 11, 9, 10, 12, 11, 10, 9, 5000])
    anomalies = find_anomalies(items, None, SOURCE)

    assert len(anomalies) == 1
    assert "Outlier" in anomalies[0] and "5000" in anomalies[0]


def test_flags_large_jump_since_last_run():
    previous = clean_items([100, 100])
    current = clean_items([100, 250])
    anomalies = find_anomalies(current, previous, SOURCE)

    assert len(anomalies) == 1
    assert "Large change" in anomalies[0] and "+150%" in anomalies[0]


def test_no_anomalies_for_normal_data():
    previous = clean_items([10, 11, 12, 10, 9, 10, 11, 12])
    current = clean_items([10, 12, 12, 10, 9, 10, 11, 13])
    assert find_anomalies(current, previous, SOURCE) == []


# --- saving typed crawls -----------------------------------------------------------


@pytest.fixture
def session():
    factory = make_session_factory(make_engine("sqlite://"))
    with factory() as s:
        yield s


def crawl_of(items):
    return CrawlResult("typed_shop", items=items, pages_fetched=1, bytes_downloaded=100)


def test_typed_second_run_detects_only_real_changes(session):
    first = [raw(url="https://shop.test/a", price="$900.00"), raw(url="https://shop.test/b", price="$500.00")]
    save_crawl(session, SOURCE, crawl_of(first), utcnow())

    second = [raw(url="https://shop.test/a", price="$850.00"), raw(url="https://shop.test/b", price="$500.00")]
    summary = save_crawl(session, SOURCE, crawl_of(second), utcnow())

    # Not "failed", and no noise from the internal _hash or the added price_currency field.
    assert summary.status == "success"
    assert summary.warnings == []
    assert len(summary.changes) == 1
    change = recent_changes(session, "typed_shop")[0]
    assert (change.field, change.old_value, change.new_value) == ("price", "900.0", "850.0")


def test_rejected_items_are_counted_and_do_not_fail_the_run(session):
    items = [raw(url="https://shop.test/a"), raw(url="https://shop.test/b", price="oops")]
    summary = save_crawl(session, SOURCE, crawl_of(items), utcnow())

    assert summary.status == "success"
    assert summary.item_count == 1
    assert len(summary.rejected) == 1


def test_run_where_every_item_is_rejected_is_failed(session):
    items = [raw(url="https://shop.test/a", price="oops"), raw(url="https://shop.test/b", price="oops")]
    summary = save_crawl(session, SOURCE, crawl_of(items), utcnow())

    assert summary.status == "failed"
    assert any("rejected by validation" in w for w in summary.warnings)


def test_anomaly_is_reported_but_run_still_succeeds(session):
    save_crawl(session, SOURCE, crawl_of([raw(url="https://shop.test/a", price="$100")]), utcnow())
    summary = save_crawl(session, SOURCE, crawl_of([raw(url="https://shop.test/a", price="$900")]), utcnow())

    assert summary.status == "success"
    assert len(summary.anomalies) == 1
    assert summary.count("changed") == 1
