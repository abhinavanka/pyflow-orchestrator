def _make_dag(client, dag_id="log_demo"):
    definition = {
        "dag_id": dag_id,
        "description": "log test",
        "tasks": [
            {"task_id": "first", "operation": "echo", "params": {"message": "one"}},
            {"task_id": "second", "operation": "echo", "params": {"message": "two"}},
        ],
    }
    assert client.post("/dags", json=definition).status_code == 201
    return dag_id


def _run_to_completion(client, dag_id):
    response = client.post(f"/dags/{dag_id}/runs", params={"wait": True})
    assert response.status_code == 201
    return response.json()["run_id"]


def test_run_logs_record_task_lifecycle(client):
    run_id = _run_to_completion(client, _make_dag(client))

    response = client.get(f"/runs/{run_id}/logs")
    assert response.status_code == 200
    lines = response.json()

    for task_id in ("first", "second"):
        messages = [line["message"] for line in lines if line["task_id"] == task_id]
        assert any("started" in m for m in messages)
        assert any("succeeded" in m for m in messages)

    ids = [line["id"] for line in lines]
    assert ids == sorted(ids)
    assert all(line["level"] in {"INFO", "WARNING", "ERROR"} for line in lines)


def test_run_logs_can_be_filtered_by_task(client):
    run_id = _run_to_completion(client, _make_dag(client))

    lines = client.get(f"/runs/{run_id}/logs", params={"task_id": "first"}).json()
    assert lines
    assert {line["task_id"] for line in lines} == {"first"}


def test_run_logs_after_id_returns_only_newer_lines(client):
    run_id = _run_to_completion(client, _make_dag(client))

    everything = client.get(f"/runs/{run_id}/logs").json()
    cutoff = everything[0]["id"]
    newer = client.get(f"/runs/{run_id}/logs", params={"after_id": cutoff}).json()
    assert [line["id"] for line in newer] == [line["id"] for line in everything[1:]]


def test_run_logs_unknown_run_returns_404(client):
    assert client.get("/runs/does-not-exist/logs").status_code == 404