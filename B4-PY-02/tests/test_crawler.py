import httpx
import pytest
from pydantic import ValidationError

from dataharvest.config import SourceConfig
from dataharvest.crawler import crawl, parse_page

SOURCE = SourceConfig(
    name="test_books",
    start_url="https://shop.test/index.html",
    item_selector="article.product_pod",
    fields={
        "title": {"selector": "h3 a", "attr": "title"},
        "price": {"selector": "p.price_color", "attr": "text"},
        "url": {"selector": "h3 a", "attr": "href"},
    },
    key_field="url",
    next_page_selector="li.next a",
    max_pages=5,
    delay_seconds=0,
)

PAGE_1 = """
<html><body>
  <article class="product_pod">
    <h3><a href="book-1.html" title="Book One">Book One</a></h3>
    <p class="price_color">&pound;10.00</p>
  </article>
  <article class="product_pod">
    <h3><a href="book-2.html" title="Book Two">Book Two</a></h3>
    <p class="price_color">&pound;20.50</p>
  </article>
  <ul><li class="next"><a href="page-2.html">next</a></li></ul>
</body></html>
"""

PAGE_2 = """
<html><body>
  <article class="product_pod">
    <h3><a href="book-3.html" title="Book Three">Book Three</a></h3>
    <p class="price_color">&pound;5.00</p>
  </article>
</body></html>
"""

PAGES = {"/index.html": PAGE_1, "/page-2.html": PAGE_2}


def make_client(pages, robots=None):
    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/robots.txt":
            if robots is None:
                return httpx.Response(404)
            return httpx.Response(200, text=robots)
        if path in pages:
            return httpx.Response(200, content=pages[path].encode("utf-8"))
        return httpx.Response(404)

    return httpx.Client(transport=httpx.MockTransport(handler))


def test_parse_page_extracts_items_and_next_link():
    items, next_url = parse_page(PAGE_1, "https://shop.test/index.html", SOURCE)

    assert len(items) == 2
    assert items[0] == {
        "title": "Book One",
        "price": "\u00a310.00",
        "url": "https://shop.test/book-1.html",
    }
    assert next_url == "https://shop.test/page-2.html"


def test_parse_page_gives_none_for_missing_fields():
    html = '<article class="product_pod"><h3><a href="x.html" title="X">X</a></h3></article>'
    items, next_url = parse_page(html, "https://shop.test/index.html", SOURCE)

    assert items[0]["price"] is None
    assert next_url is None


def test_crawl_follows_pagination_and_counts_bandwidth():
    result = crawl(SOURCE, client=make_client(PAGES))

    assert result.success
    assert [item["title"] for item in result.items] == ["Book One", "Book Two", "Book Three"]
    assert result.pages_fetched == 2
    assert result.bytes_downloaded == len(PAGE_1.encode()) + len(PAGE_2.encode())


def test_crawl_stops_at_max_pages():
    source = SOURCE.model_copy(update={"max_pages": 1})
    result = crawl(source, client=make_client(PAGES))

    assert result.pages_fetched == 1
    assert len(result.items) == 2


def test_crawl_waits_between_pages():
    source = SOURCE.model_copy(update={"delay_seconds": 0.5})
    waits = []
    crawl(source, client=make_client(PAGES), sleep=waits.append)

    assert waits == [0.5]


def test_crawl_respects_robots_txt():
    client = make_client(PAGES, robots="User-agent: *\nDisallow: /")
    result = crawl(SOURCE, client=client)

    assert not result.success
    assert result.items == []
    assert result.pages_fetched == 0
    assert "robots.txt" in result.errors[0]


def test_crawl_records_http_errors():
    result = crawl(SOURCE, client=make_client({}))

    assert not result.success
    assert "404" in result.errors[0]


def test_config_rejects_unknown_key_field():
    with pytest.raises(ValidationError):
        SourceConfig(
            name="bad",
            start_url="https://shop.test/",
            item_selector="div",
            fields={"title": {"selector": "h1"}},
            key_field="missing",
        )


def test_config_rejects_non_http_url():
    with pytest.raises(ValidationError):
        SourceConfig(
            name="bad",
            start_url="ftp://shop.test/",
            item_selector="div",
            fields={"title": {"selector": "h1"}},
            key_field="title",
        )
