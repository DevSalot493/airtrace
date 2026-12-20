"""Celery app: beat enqueues recent archive days; `aqm work` loops claim and run them."""

import asyncio
import os
from datetime import date, timedelta

import httpx
from celery import Celery
from dotenv import load_dotenv

from aqm.cli import make_engine, seed_stations
from aqm.ingest.downloader import STATIONS, list_files
from aqm.jobs.claim import enqueue_jobs

load_dotenv()

DAYS_BACK = 10

app = Celery(
    "aqm",
    broker=os.environ.get("REDIS_URL", "redis://localhost:6379/0"),
)
app.conf.timezone = "UTC"
app.conf.beat_schedule = {
    "enqueue-recent-archive-days": {
        "task": "aqm.enqueue_recent",
        "schedule": float(os.environ.get("AQM_ENQUEUE_SECONDS", "21600")),
    }
}


async def _enqueue_recent() -> int:
    engine = make_engine()
    await seed_stations(engine)
    end = date.today()
    start = end - timedelta(days=DAYS_BACK)
    created = 0
    async with httpx.AsyncClient(timeout=60, follow_redirects=True) as client:
        for sid in STATIONS:
            found = await list_files(client, sid, start, end)
            created += await enqueue_jobs(engine, "archive", sid, [f.day for f in found])
    await engine.dispose()
    return created


def enqueue_recent() -> int:
    """Create pending archive jobs for days that have files. Existing jobs are untouched."""
    return asyncio.run(_enqueue_recent())


enqueue_recent_task = app.task(name="aqm.enqueue_recent")(enqueue_recent)
