from collections.abc import AsyncIterator
from datetime import UTC, date, datetime, timedelta

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from aqm.cli import make_engine
from aqm.ingest.api_client import Sensor
from aqm.ingest.poller import LOOKBACK, OVERLAP, plan_fetches
from aqm.jobs.claim import claim_job, enqueue_poll_jobs, finish_job

STATION = 999004
DAY = date(2025, 6, 1)
NOW = datetime(2025, 6, 10, tzinfo=UTC)


@pytest.fixture
async def engine() -> AsyncIterator[AsyncEngine]:
    db = make_engine()
    cleanup = (
        f"DELETE FROM ingestion_jobs WHERE station_id = {STATION}",
        f"DELETE FROM stations WHERE id = {STATION}",
    )
    async with db.begin() as conn:
        for sql in cleanup:
            await conn.execute(text(sql))
        await conn.execute(text(f"INSERT INTO stations (id, name) VALUES ({STATION}, 'Poll test')"))
    yield db
    async with db.begin() as conn:
        for sql in cleanup:
            await conn.execute(text(sql))
    await db.dispose()


def test_plan_skips_quiet_sensors_and_resumes_from_stored_data() -> None:
    recent = NOW - timedelta(hours=1)
    sensors = [
        Sensor(1, "pm10", "ug", recent),
        Sensor(2, "pm25", "ug", recent),
        Sensor(3, "no2", "ug", NOW - timedelta(days=30)),
        Sensor(4, "so2", "ug", None),
    ]
    latest = {("pm25", "ug"): NOW - timedelta(hours=3)}
    plan = plan_fetches(sensors, latest, NOW)
    assert [(s.id, start) for s, start in plan] == [
        (1, NOW - LOOKBACK),
        (2, NOW - timedelta(hours=3) - OVERLAP),
    ]


async def test_poll_job_is_rearmed_only_after_it_finishes(engine: AsyncEngine) -> None:
    assert await enqueue_poll_jobs(engine, [STATION], DAY) == 1
    job = await claim_job(engine, "w", 30, kind="api", station_ids=[STATION])
    assert job is not None
    assert await enqueue_poll_jobs(engine, [STATION], DAY) == 0
    assert await finish_job(engine, job.id, "w")
    assert await enqueue_poll_jobs(engine, [STATION], DAY) == 1
    again = await claim_job(engine, "w", 30, kind="api", station_ids=[STATION])
    assert again is not None
    assert (again.id, again.attempts) == (job.id, 1)
