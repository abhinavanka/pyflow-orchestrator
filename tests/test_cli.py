import json
from types import SimpleNamespace

from typer.testing import CliRunner

from pyflow import runner
from pyflow.cli import app

cli = CliRunner()

DAG = {
    "dag_id": "cli_demo",
    "description": "cli test",
    "schedule": "0 * * * *",
    "tasks": [{"task_id": "start", "operation": "echo", "params": {"message": "hi"}}],
}


def _route_cli_to_test_client(client, monkeypatch):
    """Make the CLI's HTTP calls go to the in-memory test app."""
    monkeypatch.setenv("PYFLOW_URL", "http://testserver")

    def fake_request(method, url, timeout=None, **kwargs):
        return client.request(method, url.replace("http://testserver", ""), **kwargs)

    monkeypatch.setattr("pyflow.cli.httpx.request", fake_request)
    monkeypatch.setattr(runner, "launch", lambda *a, **k: SimpleNamespace(task=None))


def _submit(tmp_path):
    path = tmp_path / "dag.json"
    path.write_text(json.dumps(DAG), encoding="utf-8")
    return cli.invoke(app, ["submit", str(path)])


def test_cli_submit_and_list_dags(client, monkeypatch, tmp_path):
    _route_cli_to_test_client(client, monkeypatch)

    result = _submit(tmp_path)
    assert result.exit_code == 0
    assert "Created DAG cli_demo" in result.output

    listing = cli.invoke(app, ["dags"])
    assert listing.exit_code == 0
    assert "cli_demo" in listing.output


def test_cli_trigger_then_status(client, monkeypatch, tmp_path):
    _route_cli_to_test_client(client, monkeypatch)
    _submit(tmp_path)

    triggered = cli.invoke(app, ["trigger", "cli_demo"])
    assert triggered.exit_code == 0
    run_id = triggered.output.split("Run started:")[1].split()[0]

    shown = cli.invoke(app, ["status", run_id])
    assert shown.exit_code == 0
    assert run_id in shown.output
    assert "start" in shown.output


def test_cli_backfill(client, monkeypatch, tmp_path):
    _route_cli_to_test_client(client, monkeypatch)
    _submit(tmp_path)

    result = cli.invoke(
        app,
        [
            "backfill", "cli_demo",
            "--start", "2026-01-01T00:00:00+00:00",
            "--end", "2026-01-01T02:00:00+00:00",
        ],
    )
    assert result.exit_code == 0
    assert "3 created" in result.output


def test_cli_unknown_run_exits_with_error(client, monkeypatch):
    _route_cli_to_test_client(client, monkeypatch)

    result = cli.invoke(app, ["status", "does-not-exist"])
    assert result.exit_code == 1
    assert "404" in result.output


def test_cli_reports_unreachable_api(monkeypatch):
    monkeypatch.setenv("PYFLOW_URL", "http://127.0.0.1:9")

    result = cli.invoke(app, ["dags"])
    assert result.exit_code == 2
    assert "Cannot reach" in result.output