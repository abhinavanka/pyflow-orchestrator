import pytest
from fastapi.testclient import TestClient

from dataharvest.api import DEV_KEY, app, get_session
from dataharvest.config import SourceConfig
from dataharvest.crawler import CrawlResult
from dataharvest.db import make_engine, make_session_factory, utcnow
from dataharvest.store import save_crawl

SOURCE = SourceConfig(
    name="shop",
    start_url="https://shop.test/",
    item_selector="div",
    key_field="url",
    fields={
        "name": {"selector": "a", "required": True},
        "price": {"selector": "span", "type": "price", "required": True},
        "note": {"selector": "em"},
        "url": {"selector": "a", "type": "url"},
    },
)

AUTH = {"X-API-Key": DEV_KEY}


def raw_items(count=25, price_of=lambda i: 10 + i):
    return [
        {
            "name": f"Item {i:02d}",
            "price": f"${price_of(i)}",
            "note": "on sale" if i % 5 == 0 else None,
            "url": f"https://shop.test/{i}",
        }
        for i in range(count)
    ]


def crawl_of(items):
    return CrawlResult("shop", items=items, pages_fetched=1, bytes_downloaded=500)


@pytest.fixture
def factory():
    return make_session_factory(make_engine("sqlite://"))


@pytest.fixture
def client(factory, monkeypatch):
    monkeypatch.delenv("DATAHARVEST_API_KEYS", raising=False)

    def override():
        with factory() as session:
            yield session

    app.dependency_overrides[get_session] = override
    with factory() as session:
        save_crawl(session, SOURCE, crawl_of(raw_items()), utcnow())
    yield TestClient(app)
    app.dependency_overrides.clear()


# -- security ---------------------------------------------------------------------


def test_health_is_open(client):
    assert client.get("/health").json()["status"] == "ok"


def test_data_endpoints_need_a_key(client):
    assert client.get("/sources").status_code == 401
    assert client.get("/sources", headers={"X-API-Key": "wrong"}).status_code == 401
    assert client.get("/sources/shop/items").status_code == 401
    assert client.get("/runs").status_code == 401
    assert client.get("/sources", headers=AUTH).status_code == 200


def test_keys_can_be_configured_with_an_environment_variable(client, monkeypatch):
    monkeypatch.setenv("DATAHARVEST_API_KEYS", "alpha, beta")

    assert client.get("/sources", headers={"X-API-Key": "alpha"}).status_code == 200
    assert client.get("/sources", headers={"X-API-Key": "beta"}).status_code == 200
    assert client.get("/sources", headers=AUTH).status_code == 401  # dev key is off now


# -- listing, paging ---------------------------------------------------------------


def test_list_sources(client):
    data = client.get("/sources", headers=AUTH).json()

    assert data[0]["source"] == "shop"
    assert data[0]["last_run"]["status"] == "success"
    assert data[0]["last_success"]["items"] == 25


def test_pagination(client):
    first = client.get("/sources/shop/items?page_size=10", headers=AUTH).json()
    assert (first["total"], first["pages"], first["page"]) == (25, 3, 1)
    assert len(first["items"]) == 10

    last = client.get("/sources/shop/items?page_size=10&page=3", headers=AUTH).json()
    assert len(last["items"]) == 5

    beyond = client.get("/sources/shop/items?page_size=10&page=9", headers=AUTH).json()
    assert beyond["items"] == []


def test_page_size_is_limited(client):
    assert client.get("/sources/shop/items?page_size=101", headers=AUTH).status_code == 422
    assert client.get("/sources/shop/items?page=0", headers=AUTH).status_code == 422


def test_internal_fields_are_hidden(client):
    item = client.get("/sources/shop/items", headers=AUTH).json()["items"][0]

    assert "_hash" not in item
    assert item["price"] == 10.0
    assert item["price_currency"] == "USD"


def test_unknown_source_is_404(client):
    assert client.get("/sources/nope/items", headers=AUTH).status_code == 404
    assert client.get("/sources/nope/changes", headers=AUTH).status_code == 404


# -- filters, search, sorting ------------------------------------------------------


def test_numeric_filters(client):
    data = client.get("/sources/shop/items?price__gte=15&price__lte=20&page_size=100", headers=AUTH).json()

    assert data["total"] == 6
    assert all(15 <= item["price"] <= 20 for item in data["items"])


def test_exact_and_contains_filters(client):
    exact = client.get("/sources/shop/items?name=item 03", headers=AUTH).json()
    assert exact["total"] == 1

    contains = client.get("/sources/shop/items?name__contains=item 1&page_size=100", headers=AUTH).json()
    assert contains["total"] == 10  # Item 10 .. Item 19


def test_not_equal_includes_items_missing_the_field(client):
    data = client.get("/sources/shop/items?note__ne=on sale&page_size=100", headers=AUTH).json()
    assert data["total"] == 20


def test_text_search(client):
    data = client.get("/sources/shop/items?q=ON SALE&page_size=100", headers=AUTH).json()
    assert data["total"] == 5


def test_bad_filters_are_rejected(client):
    assert client.get("/sources/shop/items?price__gte=abc", headers=AUTH).status_code == 422
    assert client.get("/sources/shop/items?price__near=5", headers=AUTH).status_code == 422


def test_sorting(client):
    ascending = client.get("/sources/shop/items?sort=price&page_size=100", headers=AUTH).json()["items"]
    descending = client.get("/sources/shop/items?sort=-price&page_size=100", headers=AUTH).json()["items"]

    assert [i["price"] for i in ascending] == sorted(i["price"] for i in ascending)
    assert descending[0]["price"] == 34.0

    by_note = client.get("/sources/shop/items?sort=note&page_size=100", headers=AUTH).json()["items"]
    assert by_note[0]["note"] == "on sale"
    assert by_note[-1]["note"] is None  # items without the field come last


# -- exports -----------------------------------------------------------------------


def test_json_export(client):
    response = client.get("/sources/shop/export?format=json&price__lt=12", headers=AUTH)

    assert response.status_code == 200
    assert "attachment" in response.headers["content-disposition"]
    assert ".json" in response.headers["content-disposition"]
    assert [item["price"] for item in response.json()] == [10.0, 11.0]


def test_csv_export(client):
    response = client.get("/sources/shop/export?format=csv&sort=price", headers=AUTH)

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/csv")
    lines = response.text.lstrip(chr(0xFEFF)).strip().splitlines()
    assert lines[0].split(",")[:2] == ["name", "price"]
    assert len(lines) == 26  # header + 25 items
    assert "_hash" not in lines[0]


def test_export_format_is_validated(client):
    assert client.get("/sources/shop/export?format=xml", headers=AUTH).status_code == 422


# -- changes and runs --------------------------------------------------------------


def test_changes_after_a_second_crawl(client, factory):
    with factory() as session:
        save_crawl(session, SOURCE, crawl_of(raw_items(price_of=lambda i: 40 if i == 3 else 10 + i)), utcnow())

    changes = client.get("/sources/shop/changes", headers=AUTH).json()
    assert len(changes) == 1
    assert (changes[0]["change_type"], changes[0]["field"]) == ("changed", "price")
    assert (changes[0]["old_value"], changes[0]["new_value"]) == ("13.0", "40.0")

    assert client.get("/sources/shop/changes?change_type=new", headers=AUTH).json() == []
    assert client.get("/sources/shop/changes?change_type=bogus", headers=AUTH).status_code == 422


def test_runs_and_run_detail(client, factory):
    with factory() as session:
        save_crawl(session, SOURCE, crawl_of(raw_items(price_of=lambda i: 500 if i == 3 else 10 + i)), utcnow())

    runs = client.get("/runs", headers=AUTH).json()
    assert [r["run_id"] for r in runs] == [2, 1]  # newest first
    assert runs[0]["bytes_downloaded"] == 500

    assert len(client.get("/runs?status=failed", headers=AUTH).json()) == 0
    assert len(client.get("/runs?source=shop&limit=1", headers=AUTH).json()) == 1

    detail = client.get("/runs/2", headers=AUTH).json()
    # 13 -> 500 is both far from its peers and a huge jump since the last crawl.
    assert any("Outlier" in a for a in detail["anomalies"])
    assert any("Large change" in a for a in detail["anomalies"])
    assert client.get("/runs/999", headers=AUTH).status_code == 404


def test_source_with_only_failed_crawls_has_no_items(factory, client):
    with factory() as session:
        save_crawl(session, SOURCE.model_copy(update={"name": "broken"}),
                   CrawlResult("broken", items=[], pages_fetched=0, errors=["boom"]), utcnow())

    response = client.get("/sources/broken/items", headers=AUTH)
    assert response.status_code == 404
    assert "no successful crawl" in response.json()["detail"]
