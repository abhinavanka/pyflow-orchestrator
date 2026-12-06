# Python Development Internship Projects

![tests](https://github.com/abhinavanka/pyflow-orchestrator/actions/workflows/tests.yml/badge.svg)

Two engineering projects for the Python Development specialization track.

| Project | What it is | Live demo | Tests |
|---|---|---|---|
| [B4-PY-01 - PyFlow Orchestrator](B4-PY-01/) | Workflow orchestration: DAGs, retries, cron schedules, backfills, monitoring console | [Console](https://pyflow-api-5wos.onrender.com/console/) / [API docs](https://pyflow-api-5wos.onrender.com/docs) | 105 passed |
| [B4-PY-02 - DataHarvest](B4-PY-02/) | Web crawling, change detection, validation, secured API and admin dashboard | [API docs](https://dataharvest-api.onrender.com/docs) / [Admin dashboard](https://dataharvest-api.onrender.com/admin) | 101 passed (99 + 2 that need Redis) |

## For reviewers

- Both demos run on a free hosting plan that sleeps when idle, so the **first request can take
  about 50 seconds**. After that they respond normally.
- **PyFlow:** open the console, press **Trigger** on any workflow, then open the run to see the
  task graph, Gantt chart and live logs. `nightly_report` triggers itself every 5 minutes.
- **DataHarvest:** open `/docs`, press **Authorize** and enter the public demo key
  `demo-reviewer-key`. On `/admin`, enter the same key and press **Connect / Refresh**.
- Setup instructions, architecture diagrams, API tables, test results and benchmark numbers are
  in each project's README.

## Technology stack

Python, FastAPI, PostgreSQL, SQLAlchemy, Pydantic, asyncio, React, Playwright, BeautifulSoup,
HTTPX, Celery, Redis and Docker.

## Documentation

- [PyFlow documentation and setup](B4-PY-01/README.md)
- [DataHarvest documentation and setup](B4-PY-02/README.md)

## Test results

Last verified on 4 December 2026.

| Project | Passed | Failed |
|---|---:|---:|
| PyFlow Orchestrator | 105 | 0 |
| DataHarvest (2 tests need Redis running) | 101 | 0 |
| Total | 206 | 0 |

## Performance

Measured on one development computer (Python 3.14.7, Windows 11). Full tables and method are in
[B4-PY-01/benchmarks](B4-PY-01/benchmarks/) and [B4-PY-02/benchmarks](B4-PY-02/benchmarks/).

| | Highlight |
|---|---|
| PyFlow engine | 20,669 tasks/s on a 502-task fan-out; 20 parallel 0.5 s tasks finish in 0.52 s (19.1x faster than serial) |
| PyFlow API | persisted 20-task run p50 473 ms; list endpoints p50 2 to 43 ms |
| DataHarvest pipeline | 96,293 items/s validated; 54 pages/s crawled from a local site; 21,754 items/s saved with change detection |
| DataHarvest API | p50 32 ms for a filtered, sorted page from 5,000 stored items |

## Developer

Abhina Vanka

Python Development Internship

## Demo videos, slides and reflections

- [PyFlow demo video](https://drive.google.com/file/d/1EJaY7FjYlwS5hCLkNDuzo-p2yXonnUvN/view)
- [DataHarvest demo video](https://drive.google.com/file/d/1mw-Zllh_HwT2ezyfoIFp_w3_xDisXcXa/view)
- [All submission files on Google Drive](https://drive.google.com/drive/folders/1LAYb7gcUnAaLUpWW78il3XD6F3CEEhbJ)
- [Presentation (PDF)](docs/Presentation.pdf)
- [Reflection: PyFlow](docs/REFLECTION_PyFlow.md)
- [Reflection: DataHarvest](docs/REFLECTION_DataHarvest.md)
