from fastapi.testclient import TestClient

from dataharvest.api import app, DEV_KEY, get_session
from dataharvest.db import (
    CrawlRunRecord,
    make_engine,
    make_session_factory,
)


def test_admin_dashboard():
    client = TestClient(app)
    response = client.get("/admin")
    assert response.status_code == 200
    assert "DataHarvest" in response.text
    assert "Crawl History" in response.text


def test_admin_requires_key():
    client = TestClient(app)
    assert client.get("/admin/stats").status_code == 401


def test_admin_statistics(monkeypatch):
    monkeypatch.delenv("DATAHARVEST_API_KEYS", raising=False)
    factory = make_session_factory(make_engine("sqlite://"))

    with factory() as session:
        session.add_all([
            CrawlRunRecord(
                source="books",
                status="success",
                items_count=60,
                pages_fetched=3,
                bytes_downloaded=150000,
            ),
            CrawlRunRecord(
                source="books",
                status="failed",
                items_count=0,
                pages_fetched=1,
                bytes_downloaded=500,
            ),
        ])
        session.commit()

    def override():
        with factory() as session:
            yield session

    app.dependency_overrides[get_session] = override

    try:
        client = TestClient(app)
        response = client.get(
            "/admin/stats",
            headers={"X-API-Key": DEV_KEY},
        )
        assert response.status_code == 200

        data = response.json()
        assert data["total_runs"] == 2
        assert data["successful_runs"] == 1
        assert data["failed_runs"] == 1
        assert data["success_rate"] == 50.0
        assert data["total_items"] == 60
        assert data["total_bytes"] == 150500
        assert len(data["recent_runs"]) == 2
    finally:
        app.dependency_overrides.pop(get_session, None)
