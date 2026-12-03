"""HTTP transport with optional proxy rotation."""

import httpx

from dataharvest.proxies import ProxyPool


class ProxyTransport(httpx.BaseTransport):
    def __init__(self, pool):
        self.pool = pool
        self.transports = {}
        self.routes = {}

    def handle_request(self, request):
        origin = (
            request.url.scheme,
            request.url.host,
            request.url.port,
        )

        proxy = self.routes.get(origin)

        if proxy is None:
            proxy = self.pool.acquire()

        if proxy is None:
            raise httpx.ConnectError(
                "No healthy proxies available",
                request=request,
            )

        self.routes[origin] = proxy

        try:
            if proxy not in self.transports:
                self.transports[proxy] = httpx.HTTPTransport(
                    proxy=proxy,
                    retries=0,
                )

            response = self.transports[proxy].handle_request(
                request
            )

        except (httpx.ProxyError, httpx.ConnectError,
                httpx.ConnectTimeout):
            self.pool.failure(proxy)
            self.routes.pop(origin, None)

            raise httpx.ConnectError(
                "Proxy connection failed",
                request=request,
            ) from None

        self.pool.success(proxy)
        return response

    def close(self):
        try:
            for transport in self.transports.values():
                transport.close()
        finally:
            self.pool.close()


def make_http_client(source, user_agent):
    options = {
        "headers": {"User-Agent": user_agent},
        "timeout": 20,
        "follow_redirects": False,
        "trust_env": False,
    }

    if source.use_proxies:
        pool = ProxyPool(
            failure_threshold=source.proxy_failure_threshold,
            cooldown_seconds=source.proxy_cooldown_seconds,
        )

        options["transport"] = ProxyTransport(pool)

    return httpx.Client(**options)
