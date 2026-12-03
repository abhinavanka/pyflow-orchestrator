from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from uuid import uuid4

import pytest
from redis.exceptions import RedisError

from dataharvest.config import SourceConfig
from dataharvest.crawler import crawl
from dataharvest.proxies import ProxyPool


@pytest.fixture
def local_proxy(monkeypatch):
    requests_seen = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            requests_seen.append(self.path)

            if self.path.endswith("/robots.txt"):
                body = b"User-agent: *\nDisallow:\n"
                content_type = "text/plain"

            elif self.path.endswith("/catalog"):
                body = (
                    b"<html><body>"
                    b"<article><h2>Proxy verified</h2></article>"
                    b"</body></html>"
                )
                content_type = "text/html"

            else:
                self.send_response(404)
                self.end_headers()
                return

            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(
        ("127.0.0.1", 0), Handler
    )

    proxy = f"http://127.0.0.1:{server.server_port}"

    monkeypatch.setenv("DATAHARVEST_PROXIES", proxy)

    pool = ProxyPool(proxies=[proxy])

    try:
        pool.client.ping()
    except RedisError:
        pool.close()
        server.server_close()
        pytest.skip("Redis required for proxy integration tests")

    thread = Thread(
        target=server.serve_forever,
        daemon=True,
    )
    thread.start()

    try:
        pool.client.delete(pool.key(proxy))

        yield requests_seen, pool

    finally:
        try:
            pool.client.delete(pool.key(proxy))
        finally:
            pool.close()
            server.shutdown()
            server.server_close()
            thread.join()


@pytest.mark.parametrize("mode", ["static", "js"])
def test_real_proxy_network(local_proxy, mode):
    requests_seen, pool = local_proxy

    target = (
        f"http://dataharvest-{uuid4().hex}.invalid/catalog"
    )

    source = SourceConfig(
        name=f"proxy_{mode}_test",
        start_url=target,
        render=mode,
        item_selector="article",
        fields={"title": {"selector": "h2"}},
        key_field="title",
        max_pages=1,
        max_retries=0,
        delay_seconds=0,
        use_proxies=True,
    )

    result = crawl(source)

    assert result.success, result.errors
    assert len(result.items) == 1
    assert result.items[0]["title"] == "Proxy verified"

    assert target in requests_seen
    assert any(
        url.endswith("/robots.txt")
        for url in requests_seen
    )

    health = pool.health()["proxies"][0]

    assert health["successes"] > 0
    assert health["status"] == "healthy"
