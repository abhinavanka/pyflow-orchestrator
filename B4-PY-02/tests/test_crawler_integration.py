import httpx
import pytest

from dataharvest.config import SourceConfig
from dataharvest.crawler import crawl
from dataharvest.throttling import (
    BrowserHTTPError,
    fetch_browser_with_retry,
)


SOURCE = SourceConfig(
    name="integration_test",
    start_url="https://shop.test/",
    item_selector="article",
    fields={"title": {"selector": "h2"}},
    key_field="title",
    delay_seconds=0,
)


def test_redirect_blocked_by_robots():
    visited = []

    def handler(request):
        visited.append(request.url.path)

        if request.url.path == "/robots.txt":
            return httpx.Response(
                200,
                text="User-agent: *\nDisallow: /private",
            )

        return httpx.Response(
            302,
            headers={"Location": "/private"},
        )

    with httpx.Client(
        transport=httpx.MockTransport(handler)
    ) as client:
        result = crawl(
            SOURCE, client=client, sleep=lambda _: None
        )

    assert not result.success
    assert "/private" not in visited
    assert "robots.txt" in result.errors[0]


def test_allowed_redirect():
    def handler(request):
        if request.url.path == "/robots.txt":
            return httpx.Response(404)

        if request.url.path == "/":
            return httpx.Response(
                302, headers={"Location": "/public"}
            )

        return httpx.Response(
            200,
            text="<article><h2>Book</h2></article>",
        )

    with httpx.Client(
        transport=httpx.MockTransport(handler)
    ) as client:
        result = crawl(
            SOURCE, client=client, sleep=lambda _: None
        )

    assert result.success
    assert result.items == [{"title": "Book"}]


def test_robots_rate_limit_blocks_crawl():
    def handler(request):
        return httpx.Response(429)

    with httpx.Client(
        transport=httpx.MockTransport(handler)
    ) as client:
        result = crawl(
            SOURCE, client=client, sleep=lambda _: None
        )

    assert not result.success
    assert result.pages_fetched == 0


def test_browser_retry():
    waits = []

    class Renderer:
        calls = 0

        def fetch(self, url):
            self.calls += 1

            if self.calls == 1:
                raise BrowserHTTPError(429, "5")

            return "<html></html>", url, 13

    renderer = Renderer()

    result = fetch_browser_with_retry(
        renderer, SOURCE.start_url, SOURCE, waits.append
    )

    assert result[2] == 13
    assert renderer.calls == 2
    assert waits == [5]


def test_browser_does_not_retry_404():
    waits = []

    class Renderer:
        def fetch(self, url):
            raise BrowserHTTPError(404)

    with pytest.raises(BrowserHTTPError):
        fetch_browser_with_retry(
            Renderer(),
            SOURCE.start_url,
            SOURCE,
            waits.append,
        )

    assert waits == []
