"""JavaScript page rendering using Playwright."""

from playwright.sync_api import sync_playwright
from dataharvest.throttling import BrowserHTTPError


class BrowserRenderer:
    def __init__(self, source, user_agent, proxy=None):
        self.source = source
        self.user_agent = user_agent
        self.proxy = proxy
        self.playwright = None
        self.browser = None
        self.context = None
        self.page = None
        self.navigation_guard = None
        self.blocked_url = None
        self.cdp = None
        self.downloaded_bytes = 0

    def __enter__(self):
        try:
            self.playwright = sync_playwright().start()

            options = {"headless": True}

            if self.proxy is not None:
                options["proxy"] = self.proxy

            self.browser = self.playwright.chromium.launch(
                **options
            )

            self.context = self.browser.new_context(
                user_agent=self.user_agent
            )

            self.page = self.context.new_page()

            self.cdp = self.context.new_cdp_session(
                self.page
            )

            self.cdp.on(
                "Fetch.requestPaused",
                self.check_navigation,
            )

            self.cdp.send(
                "Fetch.enable",
                {
                    "patterns": [
                        {
                            "urlPattern": "*",
                            "resourceType": "Document",
                            "requestStage": "Request",
                        }
                    ]
                },
            )


            self.page.on(
                "requestfinished",
                self.record_request_size,
            )


            self.page.set_default_timeout(
                self.source.browser_timeout_ms
            )

            return self

        except Exception:
            self.close()
            raise

    def record_request_size(self, request):
        try:
            sizes = request.sizes()

            self.downloaded_bytes += (
                sizes["responseHeadersSize"]
                + sizes["responseBodySize"]
            )
        except Exception:
            pass

    def check_navigation(self, event):
        request_id = event["requestId"]
        url = event["request"]["url"]

        allowed = True

        if self.navigation_guard is not None:
            try:
                allowed = self.navigation_guard(url)
            except Exception:
                allowed = False

        if not allowed:
            self.blocked_url = url

            self.cdp.send(
                "Fetch.failRequest",
                {
                    "requestId": request_id,
                    "errorReason": "BlockedByClient",
                },
            )
            return

        self.cdp.send(
            "Fetch.continueRequest",
            {"requestId": request_id},
        )

    def fetch(self, url):
        self.blocked_url = None
        self.downloaded_bytes = 0
        response = self.page.goto(
            url,
            wait_until="domcontentloaded",
            timeout=self.source.browser_timeout_ms,
        )

        if response is not None and response.status >= 400:
            raise BrowserHTTPError(
                response.status,
                response.headers.get("retry-after"),
            )

        if self.source.wait_for_selector:
            self.page.wait_for_selector(
                self.source.wait_for_selector,
                state="attached",
            )

        if self.source.render_wait_ms:
            self.page.wait_for_timeout(
                self.source.render_wait_ms
            )

        html = self.page.content()

        return html, self.page.url, self.downloaded_bytes

    def close(self):
        try:
            if self.context is not None:
                self.context.close()
        finally:
            try:
                if self.browser is not None:
                    self.browser.close()
            finally:
                if self.playwright is not None:
                    self.playwright.stop()

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()
