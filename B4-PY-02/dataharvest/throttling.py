"""Retry and throttling policies for polite crawling."""

from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

import httpx


RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}


def retry_delay(source, attempt, retry_after=None):
    delay = min(
        source.backoff_seconds * (2 ** attempt),
        source.max_backoff_seconds,
    )

    if retry_after:
        try:
            requested = float(retry_after)
        except (ValueError, TypeError):
            try:
                date = parsedate_to_datetime(retry_after)

                if date.tzinfo is None:
                    date = date.replace(tzinfo=timezone.utc)

                requested = (
                    date - datetime.now(timezone.utc)
                ).total_seconds()

            except (ValueError, TypeError, OverflowError):
                requested = 0

        delay = max(delay, requested)

    return delay


def fetch_with_retry(client, url, source, sleep, allow_redirect=False):
    for attempt in range(source.max_retries + 1):
        try:
            response = client.get(url, follow_redirects=False)

        except httpx.TransportError:
            if attempt >= source.max_retries:
                raise

            sleep(retry_delay(source, attempt))
            continue

        if (
            response.status_code in RETRYABLE_STATUS_CODES
            and attempt < source.max_retries
        ):
            delay = retry_delay(
                source,
                attempt,
                response.headers.get("Retry-After"),
            )

            if delay > source.max_backoff_seconds:
                response.raise_for_status()

            sleep(delay)
            continue

        if allow_redirect and response.is_redirect:
            return response

        response.raise_for_status()
        return response

class BrowserProxyError(RuntimeError):
    pass


class BrowserHTTPError(RuntimeError):
    def __init__(self, status, retry_after=None):
        self.status = status
        self.retry_after = retry_after
        super().__init__(f"Browser HTTP error: {status}")


def fetch_browser_with_retry(renderer, url, source, sleep):
    from playwright.sync_api import TimeoutError

    for attempt in range(source.max_retries + 1):
        try:
            return renderer.fetch(url)

        except BrowserHTTPError as exc:
            if (
                exc.status not in RETRYABLE_STATUS_CODES
                or attempt >= source.max_retries
            ):
                raise

            delay = retry_delay(
                source, attempt, exc.retry_after
            )

            if delay > source.max_backoff_seconds:
                raise

            sleep(delay)

        except (TimeoutError, BrowserProxyError):
            if attempt >= source.max_retries:
                raise

            sleep(retry_delay(source, attempt))
