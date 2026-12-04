"""DataHarvest benchmark: parsing, validation, crawling, change detection and the API.

Run from the B4-PY-02 folder:   python benchmarks/bench_dataharvest.py
Writes benchmarks/results_dataharvest.md. Everything runs on this computer: a local web
server stands in for the website, and the database is in memory, so the numbers show
DataHarvest's own speed, not the speed of any real site or network.
"""

from __future__ import annotations

import platform
import statistics
import sys
import time
from datetime import date
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from fastapi.testclient import TestClient  # noqa: E402

from dataharvest.api import app, get_session  # noqa: E402
from dataharvest.config import SourceConfig  # noqa: E402
from dataharvest.crawler import CrawlResult, crawl, parse_page  # noqa: E402
from dataharvest.db import make_engine, make_session_factory, utcnow  # noqa: E402
from dataharvest.store import save_crawl  # noqa: E402
from dataharvest.validation import process  # noqa: E402

AUTH = {"X-API-Key": "dev-key-change-me"}
PAGES, PER_PAGE = 20, 50

SOURCE = SourceConfig(
    name="bench_shop",
    start_url="http://127.0.0.1:0/",
    item_selector="div.item",
    key_field="url",
    next_page_selector="a.next",
    max_pages=PAGES,
    delay_seconds=0,
    fields={
        "name": {"selector": "a.name", "required": True},
        "price": {"selector": "span.price", "type": "price", "required": True},
        "stock": {"selector": "span.stock", "type": "number"},
        "url": {"selector": "a.name", "attr": "href", "type": "url"},
    },
)


def item_html(page: int, i: int) -> str:
    n = page * PER_PAGE + i
    return (
        f'<div class="item"><a class="name" href="/p/{n}">Product {n}</a>'
        f'<span class="price">${10 + n % 90}.99</span><span class="stock">{n % 40}</span></div>'
    )


def page_html(page: int) -> str:
    items = "".join(item_html(page, i) for i in range(PER_PAGE))
    nxt = f'<a class="next" href="/page/{page + 1}">next</a>' if page + 1 < PAGES else ""
    return f"<html><body>{items}{nxt}</body></html>"


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/robots.txt":
            body, kind = b"User-agent: *\nDisallow:\n", "text/plain"
        else:
            page = int(self.path.rsplit("/", 1)[-1]) if self.path.startswith("/page/") else 0
            body, kind = page_html(page).encode(), "text/html"
        self.send_response(200)
        self.send_header("Content-Type", kind)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


def raw_items(count: int, bump_every: int = 0) -> list[dict]:
    return [
        {
            "name": f"Product {n}",
            "price": f"${10 + n % 90}.99" if not (bump_every and n % bump_every == 0) else f"${11 + n % 90}.99",
            "stock": str(n % 40),
            "url": f"http://shop.test/p/{n}",
        }
        for n in range(count)
    ]


def pct(values: list[float], p: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(len(ordered) * p))]


def timeit(fn, repeats: int = 5) -> float:
    fn()  # warm-up
    times = []
    for _ in range(repeats):
        started = time.perf_counter()
        fn()
        times.append(time.perf_counter() - started)
    return statistics.median(times)


def main() -> None:
    print("Running DataHarvest benchmark (about 1 minute)...")
    rows = []

    # 1. Parsing
    html = "<html><body>" + "".join(item_html(0, i) for i in range(1000)) + "</body></html>"
    t = timeit(lambda: parse_page(html, "http://shop.test/", SOURCE))
    rows.append(("Parse a page with 1,000 items", f"{t * 1000:.0f} ms", f"{1000 / t:,.0f} items/s"))

    # 2. Validation, enrichment, de-duplication, anomaly detection
    data = raw_items(10_000)
    t = timeit(lambda: process(data, SOURCE, None), repeats=3)
    rows.append(("Validate, enrich, de-duplicate 10,000 items", f"{t:.2f} s", f"{10_000 / t:,.0f} items/s"))

    # 3. End-to-end crawl of a local site
    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    Thread(target=server.serve_forever, daemon=True).start()
    live = SOURCE.model_copy(update={"start_url": f"http://127.0.0.1:{server.server_port}/page/0"})
    try:
        crawl(live)  # warm-up
        times, last = [], None
        for _ in range(3):
            started = time.perf_counter()
            last = crawl(live)
            times.append(time.perf_counter() - started)
        assert last.success and last.pages_fetched == PAGES and len(last.items) == PAGES * PER_PAGE, last.errors
        t = statistics.median(times)
        rows.append((
            f"Crawl {PAGES} pages / {PAGES * PER_PAGE:,} items from a local site (no delay)",
            f"{t:.2f} s",
            f"{PAGES / t:.0f} pages/s, {PAGES * PER_PAGE / t:,.0f} items/s, {last.bytes_downloaded / t / 1024:,.0f} KB/s",
        ))
    finally:
        server.shutdown()

    # 4. Saving a crawl and detecting changes (5,000 items, 10% changed)
    factory = make_session_factory(make_engine("sqlite://"))
    first = CrawlResult("bench_shop", items=raw_items(5000), pages_fetched=100, bytes_downloaded=1)
    with factory() as session:
        started = time.perf_counter()
        save_crawl(session, SOURCE, first, utcnow())
        t_first = time.perf_counter() - started
    second = CrawlResult("bench_shop", items=raw_items(5000, bump_every=10), pages_fetched=100, bytes_downloaded=1)
    with factory() as session:
        started = time.perf_counter()
        summary = save_crawl(session, SOURCE, second, utcnow())
        t_second = time.perf_counter() - started
    rows.append(("Save a first crawl of 5,000 items", f"{t_first:.2f} s", f"{5000 / t_first:,.0f} items/s"))
    rows.append((
        "Save a second crawl and detect changes (500 of 5,000 items changed)",
        f"{t_second:.2f} s",
        f"{len(summary.changes)} changes found, {5000 / t_second:,.0f} items/s",
    ))

    # 5. API on top of that data
    def override():
        with factory() as session:
            yield session

    app.dependency_overrides[get_session] = override
    client = TestClient(app)
    api_rows = []
    for label, path in [
        ("GET /health", "/health"),
        ("GET items, page of 20 (5,000 stored)", "/sources/bench_shop/items?page_size=20"),
        ("GET items, filter + sort + page", "/sources/bench_shop/items?price__gte=50&sort=-price&page_size=20"),
        ("GET items, text search", "/sources/bench_shop/items?q=Product 42"),
        ("GET changes", "/sources/bench_shop/changes?limit=50"),
        ("GET /admin/stats", "/admin/stats"),
    ]:
        latencies = []
        for _ in range(20):
            started = time.perf_counter()
            response = client.get(path, headers=AUTH)
            latencies.append((time.perf_counter() - started) * 1000)
            assert response.status_code == 200, (path, response.text)
        api_rows.append((label, f"p50 {statistics.median(latencies):.1f} ms", f"p95 {pct(latencies, 0.95):.1f} ms"))

    started = time.perf_counter()
    response = client.get("/sources/bench_shop/export?format=csv", headers=AUTH)
    elapsed = time.perf_counter() - started
    assert response.status_code == 200
    api_rows.append(("CSV export of all 5,000 items", f"{elapsed * 1000:.0f} ms", f"{len(response.content) / 1024:,.0f} KB file"))
    app.dependency_overrides.clear()

    lines = [
        "# DataHarvest benchmark results",
        "",
        f"Measured on {date.today().isoformat()} with Python {platform.python_version()} on {platform.system()} {platform.release()}.",
        "A local web server stands in for the website and the database is in memory, so these figures show DataHarvest's own processing speed, not any real site or network. Pipeline figures are medians after a warm-up; API figures call the app in-process.",
        "",
        "## Crawling pipeline",
        "",
        "| Scenario | Time | Result |",
        "|---|---:|---|",
    ]
    lines += [f"| {a} | {b} | {c} |" for a, b, c in rows]
    lines += ["", "## API", "", "| Scenario | Median | Detail |", "|---|---:|---|"]
    lines += [f"| {a} | {b} | {c} |" for a, b, c in api_rows]
    lines.append("")
    text = "\n".join(lines)
    print()
    print(text)
    Path(__file__).with_name("results_dataharvest.md").write_text(text, encoding="utf-8")
    print("Saved benchmarks/results_dataharvest.md")


if __name__ == "__main__":
    main()
