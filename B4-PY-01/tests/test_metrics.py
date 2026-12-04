def _make_dag(client, dag_id="metrics_demo", schedule=None):
    definition = {
        "dag_id": dag_id,
        "description": "metrics test",
        "tasks": [{"task_id": "only", "operation": "echo", "params": {"message": "hi"}}],
    }
    if schedule:
        definition["schedule"] = schedule
    assert client.post("/dags", json=definition).status_code == 201
    return dag_id


def test_metrics_with_no_runs(client):
    data = client.get("/metrics").json()
    assert data["total_runs"] == 0
    assert data["success_rate"] is None
    assert data["dags"] == []


def test_metrics_after_a_successful_run(client):
    dag_id = _make_dag(client)
    assert client.post(f"/dags/{dag_id}/runs", params={"wait": True}).status_code == 201

    data = client.get("/metrics").json()
    assert data["total_runs"] == 1
    assert data["success_rate"] == 1.0
    assert data["failed_last_24h"] == 0

    entry = data["dags"][0]
    assert entry["dag_id"] == dag_id
    assert entry["runs"] == 1
    assert entry["success"] == 1
    assert entry["avg_duration_seconds"] is not None


def test_dag_list_shows_schedule_and_last_run(client):
    dag_id = _make_dag(client, schedule="0 0 1 1 *")

    before = client.get("/dags").json()[0]
    assert before["schedule"] == "0 0 1 1 *"
    assert before["last_run"] is None

    client.post(f"/dags/{dag_id}/runs", params={"wait": True})
    after = client.get("/dags").json()[0]
    assert after["last_run"]["status"] == "success"


def test_cors_allows_the_console_origin(client):
    response = client.options(
        "/dags",
        headers={
            "Origin": "http://localhost:5173",
            "Access-Control-Request-Method": "GET",
        },
    )
    assert response.status_code == 200
    assert response.headers["access-control-allow-origin"] == "http://localhost:5173"