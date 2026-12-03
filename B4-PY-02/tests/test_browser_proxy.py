import pytest

from dataharvest.browser_proxy import browser_proxy_options
from dataharvest.config import SourceConfig
from dataharvest.throttling import (
    BrowserProxyError,
    fetch_browser_with_retry,
)


def test_browser_proxy_address():
    assert browser_proxy_options(
        "http://proxy.test:8080"
    ) == {
        "server": "http://proxy.test:8080"
    }


def test_browser_proxy_credentials():
    result = browser_proxy_options(
        "http://user:p%40ss@proxy.test:8080"
    )

    assert result["username"] == "user"
    assert result["password"] == "p@ss"
    assert result["server"] == "http://proxy.test:8080"


def test_invalid_proxy_scheme():
    with pytest.raises(ValueError):
        browser_proxy_options(
            "ftp://proxy.test:8080"
        )


def test_missing_proxy_port():
    with pytest.raises(ValueError):
        browser_proxy_options(
            "http://proxy.test"
        )


def test_browser_proxy_retry():
    source = SourceConfig(
        name="proxy_test",
        start_url="https://example.com",
        item_selector="article",
        fields={"title": {"selector": "h2"}},
        key_field="title",
    )

    waits = []

    class Renderer:
        calls = 0

        def fetch(self, url):
            self.calls += 1

            if self.calls == 1:
                raise BrowserProxyError("Connection failed")

            return "<html></html>", url, 100

    renderer = Renderer()

    result = fetch_browser_with_retry(
        renderer,
        source.start_url,
        source,
        waits.append,
    )

    assert renderer.calls == 2
    assert waits == [1]
    assert result[2] == 100
