"""DataHarvest admin dashboard and monitoring endpoints."""

from pathlib import Path

from fastapi import Depends
from fastapi.responses import HTMLResponse
from sqlalchemy import select

from dataharvest.db import CrawlRunRecord


def register_admin(app, get_session, require_api_key):

    @app.get("/admin", response_class=HTMLResponse, tags=["admin"])
    def admin_dashboard():
        return Path(__file__).with_name("dashboard.html").read_text(
            encoding="utf-8"
        )

    @app.get(
        "/admin/stats",
        dependencies=[Depends(require_api_key)],
        tags=["admin"],
    )
    def admin_stats(session=Depends(get_session)):
        runs = session.scalars(
            select(CrawlRunRecord).order_by(CrawlRunRecord.id.desc())
        ).all()

        total = len(runs)
        successful = sum(r.status == "success" for r in runs)
        failed = sum(r.status == "failed" for r in runs)

        return {
            "total_runs": total,
            "successful_runs": successful,
            "failed_runs": failed,
            "success_rate": round(successful / total * 100, 2) if total else 0,
            "total_items": sum(r.items_count for r in runs),
            "total_pages": sum(r.pages_fetched for r in runs),
            "total_bytes": sum(r.bytes_downloaded for r in runs),
            "total_rejected": sum(r.rejected_count or 0 for r in runs),
            "total_duplicates": sum(r.duplicate_count or 0 for r in runs),
            "proxy_health": {
                "status": "not_configured",
                "proxies": [],
            },
            "recent_runs": [
                {
                    "id": r.id,
                    "source": r.source,
                    "status": r.status,
                    "items": r.items_count,
                    "pages": r.pages_fetched,
                    "bytes": r.bytes_downloaded,
                    "warnings": r.warnings or [],
                    "errors": r.errors or [],
                    "anomalies": r.anomalies or [],
                }
                for r in runs[:50]
            ],
        }
