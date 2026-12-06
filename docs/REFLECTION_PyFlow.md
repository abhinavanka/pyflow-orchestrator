# Individual Reflection: PyFlow Orchestrator (B4-PY-01)

**Author:** Vanka Lakshmi Abhina

## What I built
A workflow orchestrator: DAGs defined in JSON, run by an asyncio executor with a concurrency limit, retries with exponential backoff, failure propagation (`upstream_failed`), pause/resume, a cron scheduler, backfill, webhook alerts, a FastAPI REST API, a Typer CLI and a React console. It is deployed on Render, and 105 automated tests pass.

## What I learned
- **Orchestration is mostly state management.** The hard part was not running tasks but recording honestly what happened to each one (success, failed, retrying, skipped because an upstream failed) so a run's final status is always explainable.
- **Measure before optimizing.** Running my own benchmarks exposed two real weaknesses: blocking tasks were not running in parallel as intended, and the runs list loaded each run's tasks one query at a time. I fixed these by sizing a thread pool to the concurrency limit and batching task loading, then added a test that proves real parallelism.
- **"Works on my machine" is not deployed.** The built console had `localhost:8000` baked into it. It worked locally and would have been broken for every reviewer. I fixed it so production uses same-origin URLs, and added a pre-push check that searches for `localhost:8000` in the build.
- **Deployment is part of the product.** I added example workflows that seed themselves on startup, so a reviewer opening the live link sees a working system and not an empty page.

## What was hard
Windows tooling (blocked `.exe` launchers, PowerShell quoting), Docker multi-stage builds (React build plus Python image), and keeping the README honest about limitations.

## Known limitations
No authentication on the API, the `/runs` endpoint is not paginated, and Redis is not used. Render's free tier sleeps after idle time, so the first request can take about 50 seconds.

## What I would do next
Add auth and pagination, a distributed executor so tasks can run on multiple workers, and DAG versioning.
