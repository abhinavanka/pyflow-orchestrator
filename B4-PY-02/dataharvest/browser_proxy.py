"""Proxy-aware Playwright browser management."""

from urllib.parse import urlsplit, unquote

from playwright.sync_api import Error

from dataharvest.proxies import ProxyPool
from dataharvest.renderer import BrowserRenderer


def browser_proxy_options(proxy):
    parts = urlsplit(proxy)

    if parts.scheme not in ("http", "https", "socks5"):
        raise ValueError("Unsupported proxy scheme")

    if not parts.hostname or not parts.port:
        raise ValueError("Invalid proxy address")

    host = parts.hostname

    if ":" in host:
        host = f"[{host}]"

    options = {
        "server": f"{parts.scheme}://{host}:{parts.port}"
    }

    if parts.username is not None:
        options["username"] = unquote(parts.username)

    if parts.password is not None:
        options["password"] = unquote(parts.password)

    return options


class ProxyBrowserRenderer:
    def __init__(self, source, user_agent):
        self.source = source
        self.user_agent = user_agent
        self.renderer = None
        self.navigation_guard = None
        self.proxy = None

        self.pool = ProxyPool(
            failure_threshold=source.proxy_failure_threshold,
            cooldown_seconds=source.proxy_cooldown_seconds,
        )

    def __enter__(self):
        return self

    def open_browser(self):
        self.proxy = self.pool.acquire()

        if self.proxy is None:
            raise RuntimeError("No healthy proxies available")

        self.renderer = BrowserRenderer(
            self.source,
            self.user_agent,
            proxy=browser_proxy_options(self.proxy),
        )

        try:
            self.renderer.navigation_guard = (
                self.navigation_guard
            )
            self.renderer.__enter__()
        except Exception:
            self.renderer = None
            raise RuntimeError("Proxy browser startup failed") from None

    def fetch(self, url):
        if self.renderer is None:
            self.open_browser()

        try:
            result = self.renderer.fetch(url)

        except Error as exc:
            message = str(exc)

            proxy_errors = (
                "ERR_PROXY_CONNECTION_FAILED",
                "ERR_TUNNEL_CONNECTION_FAILED",
                "ERR_SOCKS_CONNECTION_FAILED",
                "ERR_NO_SUPPORTED_PROXIES",
            )

            if any(code in message for code in proxy_errors):
                self.pool.failure(self.proxy)
                self.close_browser()

                from dataharvest.throttling import BrowserProxyError
                raise BrowserProxyError(
                    "Browser proxy connection failed"
                ) from None

            raise

        self.pool.success(self.proxy)
        return result

    def close_browser(self):
        try:
            if self.renderer is not None:
                self.renderer.close()
        finally:
            self.renderer = None
            self.proxy = None

    def __exit__(self, exc_type, exc_value, traceback):
        try:
            self.close_browser()
        finally:
            self.pool.close()
