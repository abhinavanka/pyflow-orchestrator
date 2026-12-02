"""A polite static-page crawler driven by a SourceConfig.

Politeness rules built in: it reads robots.txt before fetching, waits between
requests, and identifies itself with its own User-Agent.
"""

from __future__ import annotations

import sys
import time
from dataclasses import dataclass, field
from typing import Any, Callable
from urllib import robotparser
from urllib.parse import urljoin, urlparse

import httpx
from bs4 import BeautifulSoup

from dataharvest.config import SourceConfig, load_source

USER_AGENT = "DataHarvestBot/0.1 (internship project)"


@dataclass
class CrawlResult:
    source: str
    items: list[dict[str, Any]] = field(default_factory=list)
    pages_fetched: int = 0
    bytes_downloaded: int = 0
    errors: list[str] = field(default_factory=list)

    @property
    def success(self) -> bool:
        return not self.errors and self.pages_fetched > 0


class RobotsCache:
    """Downloads each site's robots.txt once and answers: may I fetch this URL?"""

    def __init__(self, client: httpx.Client) -> None:
        self.client = client
        self.parsers: dict[str, robotparser.RobotFileParser] = {}

    def allowed(self, url: str) -> bool:
        parts = urlparse(url)
        origin = f"{parts.scheme}://{parts.netloc}"
        if origin not in self.parsers:
            self.parsers[origin] = self._load(origin)
        return self.parsers[origin].can_fetch(USER_AGENT, url)

    def _load(self, origin: str) -> robotparser.RobotFileParser:
        parser = robotparser.RobotFileParser()
        try:
            response = self.client.get(origin + "/robots.txt")
        except httpx.HTTPError:
            parser.disallow_all = True  # cannot check the rules, so stay on the safe side
            return parser
        if response.status_code == 200:
            parser.parse(response.text.splitlines())
        elif response.status_code >= 500 or response.status_code in (401, 403):
            parser.disallow_all = True
        else:
            parser.allow_all = True  # no robots.txt means no restrictions
        return parser


def parse_page(
    html: str, page_url: str, source: SourceConfig
) -> tuple[list[dict[str, Any]], str | None]:
    """Pull the items and the next-page link out of one HTML page."""
    soup = BeautifulSoup(html, "html.parser")

    items: list[dict[str, Any]] = []
    for node in soup.select(source.item_selector):
        item: dict[str, Any] = {}
        for name, rule in source.fields.items():
            element = node.select_one(rule.selector)
            if element is None:
                item[name] = None
            elif rule.attr == "text":
                item[name] = element.get_text(" ", strip=True)
            else:
                value = element.get(rule.attr)
                if value and rule.attr in ("href", "src"):
                    value = urljoin(page_url, value)
                item[name] = value
        items.append(item)

    next_url = None
    if source.next_page_selector:
        link = soup.select_one(source.next_page_selector)
        href = link.get("href") if link else None
        if href:
            next_url = urljoin(page_url, href)
    return items, next_url


def crawl(
    source: SourceConfig,
    client: httpx.Client | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> CrawlResult:
    if source.render != "static":
        raise NotImplementedError("JavaScript rendering is added in a later step.")

    own_client = client is None
    if client is None:
        client = httpx.Client(
            headers={"User-Agent": USER_AGENT}, timeout=20, follow_redirects=True
        )

    result = CrawlResult(source.name)
    robots = RobotsCache(client)
    url: str | None = source.start_url
    try:
        while url and result.pages_fetched < source.max_pages:
            if not robots.allowed(url):
                result.errors.append(f"Blocked by robots.txt: {url}")
                break
            try:
                response = client.get(url)
                response.raise_for_status()
            except httpx.HTTPError as exc:
                result.errors.append(f"{url}: {exc}")
                break

            html = response.content.decode("utf-8", errors="replace")
            result.pages_fetched += 1
            result.bytes_downloaded += len(response.content)
            items, url = parse_page(html, str(response.url), source)
            result.items.extend(items)

            if url and result.pages_fetched < source.max_pages:
                sleep(source.delay_seconds)
    finally:
        if own_client:
            client.close()
    return result


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if len(args) != 1:
        print("Usage: python -m dataharvest.crawler <source.yaml>")
        return 2

    result = crawl(load_source(args[0]))
    for item in result.items[:5]:
        print(item)
    print(
        f"{len(result.items)} items | {result.pages_fetched} pages | "
        f"{result.bytes_downloaded} bytes"
    )
    for error in result.errors:
        print("ERROR:", error)
    return 0 if result.success else 1


if __name__ == "__main__":
    raise SystemExit(main())
