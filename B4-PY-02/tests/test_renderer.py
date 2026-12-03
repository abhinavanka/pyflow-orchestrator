import httpx

from dataharvest.config import SourceConfig
from dataharvest.crawler import crawl


SOURCE = SourceConfig(
    name="js_test",
    start_url="https://shop.test/",
    render="js",
    item_selector="article",
    fields={"title": {"selector": "h2"}},
    key_field="title",
    wait_for_selector="article",
    delay_seconds=0,
)


class FakeRenderer:
    def __init__(self, *args):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass

    def fetch(self, url):
        html = "<article><h2>Dynamic Book</h2></article>"
        return html, url, len(html.encode("utf-8"))


def make_client(robots_status=404, robots_text=""):
    return httpx.Client(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(
                robots_status,
                text=robots_text,
            )
        )
    )


def test_js_crawl(monkeypatch):
    monkeypatch.setattr(
        "dataharvest.renderer.BrowserRenderer",
        FakeRenderer,
    )

    with make_client() as client:
        result = crawl(SOURCE, client=client)

    assert result.success
    assert result.pages_fetched == 1
    assert result.items == [{"title": "Dynamic Book"}]
    assert result.bytes_downloaded > 0


def test_js_respects_robots(monkeypatch):
    monkeypatch.setattr(
        "dataharvest.renderer.BrowserRenderer",
        FakeRenderer,
    )

    with make_client(
        200, "User-agent: *\nDisallow: /"
    ) as client:
        result = crawl(SOURCE, client=client)

    assert not result.success
    assert result.pages_fetched == 0
    assert "robots.txt" in result.errors[0]


def test_js_browser_failure(monkeypatch):
    class BrokenRenderer(FakeRenderer):
        def fetch(self, url):
            raise RuntimeError("Browser timeout")

    monkeypatch.setattr(
        "dataharvest.renderer.BrowserRenderer",
        BrokenRenderer,
    )

    with make_client() as client:
        result = crawl(SOURCE, client=client)

    assert not result.success
    assert "Browser timeout" in result.errors[0]


def test_real_browser_renders_javascript():
    from dataharvest.renderer import BrowserRenderer
    from dataharvest.crawler import USER_AGENT

    with BrowserRenderer(SOURCE, USER_AGENT) as renderer:
        renderer.page.set_content(
            """
            <html><body>
            <script>
            document.body.innerHTML =
                '<article><h2>JS Generated Book</h2></article>';
            </script>
            </body></html>
            """
        )

        assert renderer.page.locator("h2").inner_text() == (
            "JS Generated Book"
        )
