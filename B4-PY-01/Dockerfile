# Stage 1: build the React console
FROM node:22-slim AS console
WORKDIR /console
COPY frontend/package.json frontend/package-lock.json ./
RUN npm ci
COPY frontend ./
ENV VITE_API_URL=""
RUN npm run build -- --base=/console/

# Stage 2: the API, which also serves the built console
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY pyproject.toml ./
COPY pyflow ./pyflow
RUN pip install --no-cache-dir -e .

COPY dags ./dags
COPY examples ./examples
COPY --from=console /console/dist ./static

EXPOSE 8000
CMD ["sh", "-c", "exec uvicorn pyflow.api.main:app --host 0.0.0.0 --port ${PORT:-8000}"]
