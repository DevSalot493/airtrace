"""Celery app: beat enqueues recent archive days; `aqm work` loops claim and run them."""

import asyncio
import os
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import httpx
from celery import Celery
from dotenv import load_dotenv

from aqm.alerts.evaluator import run_cycle
from aqm.cli import make_engine, seed_stations
from aqm.ingest.downloader import STATIONS, list_files
from aqm.ingest.reconcile import reconcile_days
from aqm.jobs.claim import enqueue_jobs, enqueue_poll_jobs

load_dotenv()

DAYS_BACK = 10
RECONCILE_DAYS_BACK = 5

app = Celery(
    "aqm",
    broker=os.environ.get("REDIS_URL", "redis://localhost:6379/0"),
)
app.conf.timezone = "UTC"
app.conf.beat_schedule = {
    "enqueue-recent-archive-days": {
        "task": "aqm.enqueue_recent",
        "schedule": float(os.environ.get("AQM_ENQUEUE_SECONDS", "21600")),
    },
    "poll-latest-readings": {
        "task": "aqm.enqueue_poll",
        "schedule": float(os.environ.get("AQM_POLL_SECONDS", "3600")),
    },
    "reconcile-recent-archive": {
        "task": "aqm.reconcile_recent",
        "schedule": float(os.environ.get("AQM_RECONCILE_SECONDS", "86400")),
    },
    "rebuild-dirty-rollups": {
        "task": "aqm.rebuild_rollups",
        "schedule": float(os.environ.get("AQM_ROLLUP_SECONDS", "300")),
    },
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


async def _enqueue_poll() -> int:
    engine = make_engine()
    await seed_stations(engine)
    armed = await enqueue_poll_jobs(engine, list(STATIONS), datetime.now(UTC).date())
    await engine.dispose()
    return armed


def enqueue_poll() -> int:
    """Create or re-arm one API poll job per station for `aqm work` to run."""
    return asyncio.run(_enqueue_poll())


async def _reconcile_recent() -> int:
    engine = make_engine()
    end = date.today()
    async with httpx.AsyncClient(timeout=60, follow_redirects=True) as client:
        result = await reconcile_days(
            engine,
            client,
            list(STATIONS),
            end - timedelta(days=RECONCILE_DAYS_BACK),
            end,
            Path("data"),
        )
    await engine.dispose()
    return result.changed


def reconcile_recent() -> int:
    """Reload the last few archive days so patches replace API and older values."""
    return asyncio.run(_reconcile_recent())


async def _rebuild_rollups() -> int:
    engine = make_engine()
    alerts = await run_cycle(engine)
    for alert in alerts:
        print(alert)
    await engine.dispose()
    return len(alerts)


def rebuild_rollups() -> int:
    """Rebuild changed rollups and evaluate alert rules. Returns the number of alerts."""
    return asyncio.run(_rebuild_rollups())


rebuild_rollups_task = app.task(name="aqm.rebuild_rollups")(rebuild_rollups)
enqueue_poll_task = app.task(name="aqm.enqueue_poll")(enqueue_poll)
reconcile_recent_task = app.task(name="aqm.reconcile_recent")(reconcile_recent)
