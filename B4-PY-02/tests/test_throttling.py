import httpx
import pytest

from dataharvest.config import SourceConfig
from dataharvest.throttling import fetch_with_retry, retry_delay
from dataharvest.crawler import crawl


SOURCE = SourceConfig(
    name="throttle_test",
    start_url="https://shop.test/",
    item_selector="article",
    fields={"title": {"selector": "h2"}},
    key_field="title",
    delay_seconds=0,
)


def test_exponential_backoff():
    assert retry_delay(SOURCE, 0) == 1
    assert retry_delay(SOURCE, 1) == 2
    assert retry_delay(SOURCE, 2) == 4


def test_retry_after_header():
    assert retry_delay(SOURCE, 0, "10") == 10


def test_retry_recovers_from_server_error():
    statuses = iter([503, 502, 200])
    waits = []

    with httpx.Client(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(next(statuses))
        )
    ) as client:
        response = fetch_with_retry(
            client, SOURCE.start_url, SOURCE, waits.append
        )

    assert response.status_code == 200
    assert waits == [1, 2]


def test_rate_limit_retry():
    statuses = iter([429, 200])
    waits = []

    def handler(request):
        return httpx.Response(
            next(statuses),
            headers={"Retry-After": "5"},
        )

    with httpx.Client(
        transport=httpx.MockTransport(handler)
    ) as client:
        response = fetch_with_retry(
            client, SOURCE.start_url, SOURCE, waits.append
        )

    assert response.status_code == 200
    assert waits == [5]


def test_no_retry_for_not_found():
    waits = []

    with httpx.Client(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(404)
        )
    ) as client:
        with pytest.raises(httpx.HTTPStatusError):
            fetch_with_retry(
                client, SOURCE.start_url, SOURCE, waits.append
            )

    assert waits == []


def test_retry_limit():
    waits = []

    with httpx.Client(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(503)
        )
    ) as client:
        with pytest.raises(httpx.HTTPStatusError):
            fetch_with_retry(
                client, SOURCE.start_url, SOURCE, waits.append
            )

    assert waits == [1, 2, 4]


def test_long_retry_after_stops_request():
    waits = []

    with httpx.Client(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(
                429, headers={"Retry-After": "120"}
            )
        )
    ) as client:
        with pytest.raises(httpx.HTTPStatusError):
            fetch_with_retry(
                client, SOURCE.start_url, SOURCE, waits.append
            )

    assert waits == []


def test_robots_crawl_delay():
    waits = []

    source = SOURCE.model_copy(update={
        "max_pages": 2,
        "next_page_selector": "a.next",
    })

    def handler(request):
        if request.url.path == "/robots.txt":
            return httpx.Response(
                200,
                text="User-agent: *\nCrawl-delay: 5",
            )

        return httpx.Response(
            200,
            text='<article><h2>Book</h2></article>'
                 '<a class="next" href="/next">Next</a>',
        )

    with httpx.Client(
        transport=httpx.MockTransport(handler)
    ) as client:
        result = crawl(source, client=client, sleep=waits.append)

    assert result.success
    assert result.pages_fetched == 2
    assert waits == [5]
