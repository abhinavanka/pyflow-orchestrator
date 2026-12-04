"""Tests for the hosted-deployment pieces: example workflows, console serving, real parallelism."""

import asyncio
import json
import time
from pathlib import Path

from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy.orm import sessionmaker

from pyflow import DAG, run_dag
from pyflow import seed as seed_module
from pyflow.api.main import SPAFiles
from pyflow.db import DagRecord, Base, make_engine
from pyflow.definitions import DAGDefinition, build_dag

EXAMPLES = Path(__file__).resolve().parent.parent / "examples"


def test_every_example_workflow_is_valid():
    files = sorted(EXAMPLES.glob("*.json"))
    assert len(files) >= 5
    for path in files:
        definition = DAGDefinition(**json.loads(path.read_text(encoding="utf-8")))
        build_dag(definition)  # raises if the workflow is invalid


def test_seed_adds_examples_once(monkeypatch):
    engine = make_engine("sqlite://")
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    monkeypatch.setattr(seed_module, "get_session_factory", lambda: factory)

    first = seed_module.seed_examples(EXAMPLES, launch_runs=False)
    second = seed_module.seed_examples(EXAMPLES, launch_runs=False)

    assert first >= 5
    assert second == 0  # already there: nothing added twice
    with factory() as session:
        assert session.get(DagRecord, "etl_pipeline") is not None


def test_seed_skips_missing_folder(tmp_path):
    assert seed_module.seed_examples(tmp_path / "nope") == 0


def test_console_serves_pages_and_falls_back_to_index(tmp_path):
    (tmp_path / "index.html").write_text("<html>console</html>", encoding="utf-8")
    (tmp_path / "app.js").write_text("console.log(1)", encoding="utf-8")
    app = FastAPI()
    app.mount("/console", SPAFiles(directory=tmp_path), name="console")
    client = TestClient(app)

    assert client.get("/console/app.js").text == "console.log(1)"
    deep = client.get("/console/runs/some-run-id")  # a page refresh on a console route
    assert deep.status_code == 200
    assert "console" in deep.text


def test_blocking_tasks_really_run_in_parallel():
    dag = DAG("parallel")
    for i in range(12):
        dag.add_task(f"t{i}", lambda: time.sleep(0.3))

    started = time.perf_counter()
    result = asyncio.run(run_dag(dag, max_concurrency=12))
    elapsed = time.perf_counter() - started

    assert result.success
    assert elapsed < 1.2  # one after another would take 3.6 s
