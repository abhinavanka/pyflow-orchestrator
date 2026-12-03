FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY pyproject.toml ./
COPY dataharvest ./dataharvest
RUN pip install --no-cache-dir -e .

COPY sources ./sources
COPY schedules.yaml ./

EXPOSE 8001

# Create the tables, crawl the demo bookstore in the background, and serve the API.
CMD ["sh", "-c", "python -c 'from dataharvest.db import make_engine; make_engine()' && (python -m dataharvest.cli crawl sources/books.yaml &) ; exec python -m uvicorn dataharvest.api:app --host 0.0.0.0 --port ${PORT:-8001}"]
