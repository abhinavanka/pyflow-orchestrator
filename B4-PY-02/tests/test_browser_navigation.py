from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

import pytest

from dataharvest.config import SourceConfig
from dataharvest.crawler import crawl


@pytest.fixture
def local_site():
    visited = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            visited.append(self.path)

            if self.path == "/robots.txt":
                self.send_response(200)
                self.end_headers()
                self.wfile.write(
                    b"User-agent: *\nDisallow: /private\n"
                )

            elif self.path == "/start":
                self.send_response(302)
                self.send_header("Location", "/private")
                self.end_headers()

            elif self.path in ("/public", "/private"):
                self.send_response(200)
                self.send_header("Content-Type", "text/html")
                self.end_headers()
                self.wfile.write(
                    b"<article><h2>Example</h2></article>"
                )

            else:
                self.send_response(404)
                self.end_headers()

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(
        ("127.0.0.1", 0), Handler
    )

    thread = Thread(
        target=server.serve_forever,
        daemon=True,
    )
    thread.start()

    base = f"http://127.0.0.1:{server.server_port}"

    try:
        yield base, visited
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


def make_source(url):
    return SourceConfig(
        name="browser_redirect_test",
        start_url=url,
        render="js",
        item_selector="article",
        fields={"title": {"selector": "h2"}},
        key_field="title",
        max_pages=1,
        max_retries=0,
        delay_seconds=0,
    )


def test_browser_blocks_forbidden_redirect(local_site):
    base, visited = local_site

    result = crawl(make_source(base + "/start"))

    assert not result.success
    assert "/start" in visited
    assert "/private" not in visited


def test_browser_allows_public_navigation(local_site):
    base, visited = local_site

    result = crawl(make_source(base + "/public"))

    assert result.success, result.errors
    assert "/public" in visited
    assert len(result.items) == 1
    assert result.items[0]["title"] == "Example"


def test_browser_measures_network_bytes(local_site):
    base, visited = local_site

    result = crawl(make_source(base + "/public"))

    assert result.success, result.errors
    assert result.bytes_downloaded > 0
