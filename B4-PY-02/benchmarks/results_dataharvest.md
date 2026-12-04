# DataHarvest benchmark results

Measured on 2026-12-04 with Python 3.14.7 on Windows 11.
A local web server stands in for the website and the database is in memory, so these figures show DataHarvest's own processing speed, not any real site or network. Pipeline figures are medians after a warm-up; API figures call the app in-process.

## Crawling pipeline

| Scenario | Time | Result |
|---|---:|---|
| Parse a page with 1,000 items | 117 ms | 8,543 items/s |
| Validate, enrich, de-duplicate 10,000 items | 0.10 s | 96,293 items/s |
| Crawl 20 pages / 1,000 items from a local site (no delay) | 0.37 s | 54 pages/s, 2,688 items/s, 346 KB/s |
| Save a first crawl of 5,000 items | 0.22 s | 22,735 items/s |
| Save a second crawl and detect changes (500 of 5,000 items changed) | 0.23 s | 500 changes found, 21,754 items/s |

## API

| Scenario | Median | Detail |
|---|---:|---|
| GET /health | p50 2.5 ms | p95 61.1 ms |
| GET items, page of 20 (5,000 stored) | p50 32.3 ms | p95 87.9 ms |
| GET items, filter + sort + page | p50 33.9 ms | p95 82.5 ms |
| GET items, text search | p50 34.6 ms | p95 71.3 ms |
| GET changes | p50 4.3 ms | p95 6.0 ms |
| GET /admin/stats | p50 3.3 ms | p95 55.8 ms |
| CSV export of all 5,000 items | 41 ms | 255 KB file |
