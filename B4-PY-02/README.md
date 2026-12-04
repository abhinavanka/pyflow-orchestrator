# DataHarvest

A configurable web data extraction and enrichment platform with
scheduled crawling, change detection, data quality validation,
secured API delivery and administrative monitoring.

## Problem Statement

Traditional scrapers can break when websites change, produce
inconsistent data and provide limited visibility into failures.

DataHarvest addresses these challenges through configurable
extraction, historical snapshots and automated quality checks.

## Features

- YAML-based crawler configuration
- Static extraction with BeautifulSoup and HTTPX
- JavaScript rendering with Playwright and Chromium
- Configurable pagination and extraction rules
- Robots.txt enforcement and navigation protection
- Request throttling and exponential backoff
- Proxy rotation, health monitoring and cooldown management
- Historical snapshots and change detection
- Pydantic-based configuration and data quality rules
- Data enrichment, anomaly detection and deduplication
- Secured REST API with pagination and filtering
- CSV and JSON exports
- Celery and Redis scheduled crawling
- Distributed crawl locks
- Administrative monitoring dashboard
- SQLite and PostgreSQL support
- Docker and Render deployment

## Technology Stack

Python, FastAPI, BeautifulSoup, HTTPX, Playwright, Pydantic,
SQLAlchemy, Celery, Redis, PostgreSQL, SQLite and Docker.

## System Architecture

```mermaid
flowchart TD
    A[YAML Configuration] --> B[Crawler]
    C[Celery Beat] --> D[Redis Broker]
    D --> E[Celery Worker]
    E --> F[Distributed Lock]
    F --> B
    B --> G[Static Extraction]
    B --> H[Playwright Rendering]
    I[Proxy Health and Throttling] --> G
    I --> H
    G --> J[Validation and Enrichment]
    H --> J
    J --> K[Deduplication and Change Detection]
    K --> L[Database]
    L --> M[FastAPI]
    M --> N[CSV and JSON Exports]
    M --> O[Admin Dashboard]
```

## Local Installation

Requirements: Python 3.11 or newer and Docker Desktop
for Redis-backed scheduling.

Run from the B4-PY-02 directory:

    python -m venv .venv
    .\.venv\Scripts\Activate.ps1
    python -m pip install -e ".[dev]"
    python -m playwright install chromium

SQLite is used by default. PostgreSQL can be configured
through the DATABASE_URL environment variable.

## Running Crawlers

Static website:

    python -m dataharvest.cli crawl sources/books.yaml

JavaScript-rendered website:

    python -m dataharvest.cli crawl sources/quotes_js.yaml

View crawl history:

    python -m dataharvest.cli runs

View detected changes:

    python -m dataharvest.cli changes books_demo

## Scheduled Crawling

Create Redis if the container does not already exist:

    docker run -d --name dataharvest-redis -p 127.0.0.1:6380:6379 redis:7-alpine

For an existing container:

    docker start dataharvest-redis

Start the Celery worker in a separate terminal:

    python -m celery -A dataharvest.scheduler:app worker --loglevel=info --pool=solo

Start the scheduler in another terminal:

    python -m celery -A dataharvest.scheduler:app beat --loglevel=info

The default schedule runs the bookstore crawler every 300 seconds.

## REST API

Start the API:

    python -m uvicorn dataharvest.api:app --host 127.0.0.1 --port 8001

- Swagger: http://localhost:8001/docs
- Admin dashboard: http://localhost:8001/admin

Protected endpoints require an X-API-Key header.

Configure private keys using DATAHARVEST_API_KEYS.
The local development fallback is dev-key-change-me.

| Method | Endpoint | Purpose |
|---|---|---|
| GET | /health | Health check |
| GET | /sources | Available sources |
| GET | /sources/{source}/items | Extracted records |
| GET | /sources/{source}/export | CSV or JSON export |
| GET | /sources/{source}/changes | Historical changes |
| GET | /runs | Crawl history |
| GET | /runs/{run_id} | Run details |
| GET | /admin | Monitoring dashboard |
| GET | /admin/stats | Protected monitoring statistics |

Swagger provides endpoint parameters and response schemas.

## Query Parameters

`GET /sources/{source}/items` and `/sources/{source}/export` read the latest successful crawl.

| Parameter | Meaning | Example |
|---|---|---|
| `page`, `page_size` | Paging (page size 1 to 100, default 20) | `?page=2&page_size=10` |
| `sort` | Sort by a field; prefix with `-` for descending | `?sort=-price` |
| `q` | Case-insensitive text search across all text fields | `?q=history` |
| `field__gte`, `__lte`, `__gt`, `__lt` | Numeric or text comparison | `?price__gte=10&price__lte=20` |
| `field__eq`, `__ne` | Equal or not equal (`field=value` also means equal) | `?availability__ne=Out of stock` |
| `field__contains` | Substring match | `?title__contains=light` |
| `format` | On `/export`: `json` or `csv` (CSV opens correctly in Excel) | `?format=csv` |

Example: `/sources/books_demo/items?price__gte=10&price__lte=20&sort=-price&page_size=10`

Errors: `401` for a missing or wrong key, `404` for an unknown source or one with no successful
crawl, `422` for an unknown filter, a non-numeric value in a numeric filter, or a page size over 100.

## Administrative Monitoring

The dashboard displays crawl history, success rates, item counts,
page counts, recorded bandwidth, validation warnings, duplicate
counts and configured proxy health.

## Live Deployment

Hosted on Render with PostgreSQL.

- [Health Check](https://dataharvest-api.onrender.com/health)
- [API Documentation](https://dataharvest-api.onrender.com/docs)
- [Admin Dashboard](https://dataharvest-api.onrender.com/admin)

Reviewer demo key: demo-reviewer-key

This is an intentionally public evaluation key, not a private
production credential.

## Test Results

Start Redis and install Chromium before running the full suite.

    python -m pytest -q

Verified December 3, 2026:

- 101 automated tests passed with Redis running (99 passed and 2 Redis-backed proxy tests are skipped when Redis is off).
- Zero failures.
- Execution time: 16.38 seconds.
- One dependency deprecation warning.

## Observed Crawl Results

| Source | Items | Pages | Result |
|---|---:|---:|---|
| Books to Scrape | 60 | 3 | Success |
| Quotes to Scrape - JavaScript | 30 | 3 | Success |

## Performance

Measured on 4 December 2026 with Python 3.14.7 on Windows 11. A local web server stands in for the
website and the database is in memory, so these figures show DataHarvest's own processing speed,
not the speed of any real site or network. Run it with `python benchmarks/bench_dataharvest.py`;
the full output is in [benchmarks/results_dataharvest.md](benchmarks/results_dataharvest.md).

| Scenario | Result |
|---|---|
| Parse a page with 1,000 items | 117 ms (8,543 items/s) |
| Validate, enrich and de-duplicate 10,000 items | 0.10 s (96,293 items/s) |
| Crawl 20 pages (1,000 items) from a local site, no delay | 0.37 s (54 pages/s, 2,688 items/s) |
| Save a first crawl of 5,000 items | 0.22 s (22,735 items/s) |
| Save a second crawl and detect 500 changes in 5,000 items | 0.23 s (21,754 items/s) |
| `GET /sources/{source}/items`, page of 20, 5,000 items stored | p50 32.3 ms, p95 87.9 ms |
| Same with filter, sort and paging | p50 33.9 ms |
| `GET /sources/{source}/changes` | p50 4.3 ms |
| `GET /admin/stats` | p50 3.3 ms |
| CSV export of all 5,000 items | 41 ms (255 KB) |

Real crawl speed is set by the politeness delay and the target site, not by DataHarvest.

## Responsible Crawling

The crawler respects robots.txt and configurable request delays.
Operators must review website terms and obtain any necessary
permission before crawling additional targets.

## Limitations

- The Render demo verifies static crawling and API delivery.
- Cloud Chromium execution and Celery scheduling are not verified.
- Shared multi-browser pooling is not claimed.
- Commercial proxy services have not been independently verified.
- Bandwidth measurements are operational estimates.
- Item queries load the latest crawl into memory and filter it in Python, which is fast for thousands of items but does not scale to millions.
- The free demo host sleeps when idle, and the demo database is shared with PyFlow.
- Test duration is not a production throughput benchmark.

## Developer

Abhina Vanka

