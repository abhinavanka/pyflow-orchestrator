from pyflow import runner
from sqlalchemy.exc import IntegrityError


def test_backfill_creates_scheduled_runs(client, monkeypatch):
    monkeypatch.setattr(runner, "launch", lambda *args, **kwargs: None)

    definition = {
        "dag_id": "backfill_demo",
        "description": "Backfill test",
        "schedule": "0 * * * *",
        "tasks": [
            {
                "task_id": "start",
                "operation": "echo",
                "params": {"message": "hello"},
            }
        ],
    }

    create_response = client.post("/dags", json=definition)
    assert create_response.status_code == 201

    response = client.post(
        "/dags/backfill_demo/backfill",
        json={
            "start_date": "2026-01-01T00:00:00+00:00",
            "end_date": "2026-01-01T02:00:00+00:00",
        },
    )

    assert response.status_code == 202
    data = response.json()
    assert data["created_count"] == 3
    assert data["skipped_count"] == 0
    assert len(data["runs"]) == 3


def test_backfill_skips_duplicate_runs(client, monkeypatch):
    monkeypatch.setattr(runner, "launch", lambda *args, **kwargs: None)

    definition = {
        "dag_id": "duplicate_demo",
        "description": "Duplicate backfill test",
        "schedule": "0 * * * *",
        "tasks": [
            {
                "task_id": "start",
                "operation": "echo",
                "params": {"message": "hello"},
            }
        ],
    }

    client.post("/dags", json=definition)

    payload = {
        "start_date": "2026-01-01T00:00:00+00:00",
        "end_date": "2026-01-01T02:00:00+00:00",
    }

    first = client.post("/dags/duplicate_demo/backfill", json=payload)
    second = client.post("/dags/duplicate_demo/backfill", json=payload)

    assert first.status_code == 202
    assert first.json()["created_count"] == 3
    assert second.status_code == 202
    assert second.json()["created_count"] == 0
    assert second.json()["skipped_count"] == 3


def test_backfill_rejects_dag_without_schedule(client):
    definition = {
        "dag_id": "no_schedule",
        "description": "No schedule test",
        "tasks": [
            {
                "task_id": "start",
                "operation": "echo",
                "params": {"message": "hello"},
            }
        ],
    }

    client.post("/dags", json=definition)

    response = client.post(
        "/dags/no_schedule/backfill",
        json={
            "start_date": "2026-01-01T00:00:00+00:00",
            "end_date": "2026-01-01T02:00:00+00:00",
        },
    )

    assert response.status_code == 400
    
def test_backfill_rejects_missing_timezone(client):
    definition = {
        "dag_id": "timezone_demo",
        "description": "Timezone test",
        "schedule": "0 * * * *",
        "tasks": [
            {
                "task_id": "start",
                "operation": "echo",
                "params": {"message": "hello"},
            }
        ],
    }

    client.post("/dags", json=definition)

    response = client.post(
        "/dags/timezone_demo/backfill",
        json={
            "start_date": "2026-01-01T00:00:00",
            "end_date": "2026-01-01T02:00:00",
        },
    )

    assert response.status_code == 422
def test_backfill_rejects_start_date_after_end_date(client):
    definition = {
        "dag_id": "invalid_dates",
        "description": "Invalid dates test",
        "schedule": "0 * * * *",
        "tasks": [
            {
                "task_id": "start",
                "operation": "echo",
                "params": {"message": "hello"},
            }
        ],
    }

    client.post("/dags", json=definition)

    response = client.post(
        "/dags/invalid_dates/backfill",
        json={
            "start_date": "2026-01-02T00:00:00+00:00",
            "end_date": "2026-01-01T00:00:00+00:00",
        },
    )

    assert response.status_code == 422


def _hourly_dag(client, dag_id, schedule="0 * * * *"):
    definition = {
        "dag_id": dag_id,
        "description": "test",
        "schedule": schedule,
        "tasks": [
            {"task_id": "start", "operation": "echo", "params": {"message": "hi"}}
        ],
    }
    assert client.post("/dags", json=definition).status_code == 201


def test_backfill_launches_each_created_run(client, monkeypatch):
    launched = []
    monkeypatch.setattr(runner, "launch", lambda *args, **kwargs: launched.append(args[0]))
    _hourly_dag(client, "launch_demo")

    response = client.post(
        "/dags/launch_demo/backfill",
        json={
            "start_date": "2026-01-01T00:00:00+00:00",
            "end_date": "2026-01-01T02:00:00+00:00",
        },
    )

    assert response.status_code == 202
    assert len(launched) == 3
    assert len(set(launched)) == 3


def test_backfill_rejects_more_than_10000_runs(client, monkeypatch):
    monkeypatch.setattr(runner, "launch", lambda *args, **kwargs: None)
    _hourly_dag(client, "too_big", schedule="* * * * *")

    response = client.post(
        "/dags/too_big/backfill",
        json={
            "start_date": "2026-01-01T00:00:00+00:00",
            "end_date": "2026-01-09T00:00:00+00:00",
        },
    )

    assert response.status_code == 400


def test_backfill_survives_database_duplicate_race(client, monkeypatch):
    monkeypatch.setattr(runner, "launch", lambda *args, **kwargs: None)
    _hourly_dag(client, "race_demo")

    real_create_run = runner.create_run
    calls = {"n": 0}

    def flaky_create_run(session, dag_id, definition, scheduled_for=None):
        calls["n"] += 1
        if calls["n"] == 2:
            raise IntegrityError("INSERT", {}, Exception("duplicate"))
        return real_create_run(session, dag_id, definition, scheduled_for=scheduled_for)

    monkeypatch.setattr(runner, "create_run", flaky_create_run)

    response = client.post(
        "/dags/race_demo/backfill",
        json={
            "start_date": "2026-01-01T00:00:00+00:00",
            "end_date": "2026-01-01T02:00:00+00:00",
        },
    )

    assert response.status_code == 202
    data = response.json()
    assert data["created_count"] == 2
    assert data["skipped_count"] == 1