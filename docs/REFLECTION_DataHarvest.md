# Individual Reflection: DataHarvest (B4-PY-02)

**Author:** Vanka Lakshmi Abhina

## What I built
A YAML-configured web crawler: httpx + BeautifulSoup, optional Playwright rendering for JavaScript pages, robots.txt compliance, throttling with retry and backoff, a Redis-backed proxy pool with health tracking, Celery + Redis scheduling with distributed locks, validation, deduplication and anomaly detection, change detection, and a secured FastAPI (API-key auth, filtering, paging, CSV/JSON export) with an admin dashboard. It is deployed on Render; 99 tests pass, and 2 more run only when Redis is available.

## What I learned
- **Polite crawling is a design requirement.** Respecting robots.txt, throttling per host and backing off on errors are what separate a crawler from an attack.
- **Data quality matters more than data volume.** Validation, dedupe and change detection are what make the collected data trustworthy and useful.
- **Secure by default.** The API refuses requests without a valid key. The public demo key is deliberately limited to a demo deployment.
- **Be honest about test coverage.** Two tests need Redis and are skipped without it. I documented that in the README instead of claiming all tests pass everywhere.

## What was hard
Making one codebase work with SQLite locally and Postgres in production, running the crawler and API together in one free-tier container, and shared-database setup on Render.

## Known limitations
Free-tier sleep, the crawl and API share a single container, and scheduling needs Redis to run fully.

## What I would do next
Split the crawler into its own worker service, add per-key rate limits, and expand the dashboard with charts.
