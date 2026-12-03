
import httpx
import pytest

from dataharvest.transport import ProxyTransport


class FakePool:
    def __init__(self):
        self.proxies = iter([
            "http://proxy-a.test:8080",
            "http://proxy-b.test:8080",
        ])
        self.successes = []
        self.failures = []

    def acquire(self):
        return next(self.proxies, None)

    def success(self, proxy):
        self.successes.append(proxy)

    def failure(self, proxy):
        self.failures.append(proxy)

    def close(self):
        pass


class FakeTransport:
    def __init__(self, status=200, fail=False):
        self.status = status
        self.fail = fail

    def handle_request(self, request):
        if self.fail:
            raise httpx.ConnectError(
                "Connection failed",
                request=request,
            )

        return httpx.Response(self.status)

    def close(self):
        pass


def test_proxy_rotates_after_connection_failure():
    pool = FakePool()
    transport = ProxyTransport(pool)

    transport.transports = {
        "http://proxy-a.test:8080": FakeTransport(fail=True),
        "http://proxy-b.test:8080": FakeTransport(),
    }

    request = httpx.Request(
        "GET", "https://example.com"
    )

    with pytest.raises(httpx.ConnectError):
        transport.handle_request(request)

    response = transport.handle_request(request)

    assert response.status_code == 200
    assert pool.failures == [
        "http://proxy-a.test:8080"
    ]
    assert pool.successes == [
        "http://proxy-b.test:8080"
    ]

    transport.close()


def test_rate_limit_does_not_rotate_proxy():
    pool = FakePool()
    transport = ProxyTransport(pool)

    transport.transports = {
        "http://proxy-a.test:8080": FakeTransport(429),
    }

    request = httpx.Request(
        "GET", "https://example.com"
    )

    assert transport.handle_request(request).status_code == 429
    assert transport.handle_request(request).status_code == 429

    assert pool.failures == []
    assert pool.successes == [
        "http://proxy-a.test:8080",
        "http://proxy-a.test:8080",
    ]

    transport.close()


def test_no_healthy_proxies():
    pool = FakePool()
    pool.proxies = iter([])

    transport = ProxyTransport(pool)

    with pytest.raises(
        httpx.ConnectError,
        match="No healthy proxies",
    ):
        transport.handle_request(
            httpx.Request(
                "GET", "https://example.com"
            )
        )

    transport.close()
