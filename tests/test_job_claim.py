import asyncio
import os
from collections.abc import AsyncIterator
from datetime import date, timedelta

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from aqm.jobs.claim import claim_job, enqueue_jobs, fail_job, finish_job, renew_lease

STATION = 999002
FIRST_DAY = date(2020, 1, 1)


def days(n: int) -> list[date]:
    return [FIRST_DAY + timedelta(days=i) for i in range(n)]


async def clean(engine: AsyncEngine) -> None:
    async with engine.begin() as conn:
        await conn.execute(text("DELETE FROM ingestion_jobs WHERE station_id = :s"), {"s": STATION})
        await conn.execute(text("DELETE FROM stations WHERE id = :s"), {"s": STATION})


@pytest.fixture
async def engine() -> AsyncIterator[AsyncEngine]:
    url = os.environ.get("DATABASE_URL")
    if not url:
        pytest.skip("DATABASE_URL not set")
    eng = create_async_engine(url)
    await clean(eng)
    async with eng.begin() as conn:
        await conn.execute(
            text("INSERT INTO stations (id, name) VALUES (:s, 'job claim test')"), {"s": STATION}
        )
    try:
        yield eng
    finally:
        await clean(eng)
        await eng.dispose()


async def status_of(engine: AsyncEngine, job_id: int) -> tuple[str, str | None]:
    async with engine.connect() as conn:
        row = (
            await conn.execute(
                text("SELECT status, last_error FROM ingestion_jobs WHERE id = :i"), {"i": job_id}
            )
        ).one()
    return row[0], row[1]


async def test_enqueue_is_idempotent(engine: AsyncEngine) -> None:
    assert await enqueue_jobs(engine, "archive", STATION, days(5)) == 5
    assert await enqueue_jobs(engine, "archive", STATION, days(5)) == 0


async def test_ten_workers_one_job_exactly_one_wins(engine: AsyncEngine) -> None:
    await enqueue_jobs(engine, "archive", STATION, days(1))
    results = await asyncio.gather(
        *(claim_job(engine, f"w{i}", 60, station_ids=[STATION]) for i in range(10))
    )
    winners = [r for r in results if r is not None]
    assert len(winners) == 1


async def test_eight_workers_drain_thirty_jobs_each_once(engine: AsyncEngine) -> None:
    await enqueue_jobs(engine, "archive", STATION, days(30))

    async def drain(worker: str) -> list[int]:
        got: list[int] = []
        while (job := await claim_job(engine, worker, 60, station_ids=[STATION])) is not None:
            got.append(job.id)
        return got

    results = await asyncio.gather(*(drain(f"w{i}") for i in range(8)))
    ids = [i for r in results for i in r]
    assert len(ids) == 30
    assert len(set(ids)) == 30


async def test_expired_lease_is_reclaimed_and_old_owner_loses(engine: AsyncEngine) -> None:
    await enqueue_jobs(engine, "archive", STATION, days(1))
    a = await claim_job(engine, "a", 1, station_ids=[STATION])
    assert a is not None and a.attempts == 1
    assert await claim_job(engine, "b", 60, station_ids=[STATION]) is None
    await asyncio.sleep(1.3)
    b = await claim_job(engine, "b", 60, station_ids=[STATION])
    assert b is not None and b.id == a.id and b.attempts == 2
    assert not await renew_lease(engine, a.id, "a", 60)
    assert not await finish_job(engine, a.id, "a")
    assert await finish_job(engine, b.id, "b")
    assert (await status_of(engine, b.id))[0] == "done"


async def test_renew_keeps_the_job(engine: AsyncEngine) -> None:
    await enqueue_jobs(engine, "archive", STATION, days(1))
    a = await claim_job(engine, "a", 1, station_ids=[STATION])
    assert a is not None
    assert await renew_lease(engine, a.id, "a", 60)
    await asyncio.sleep(1.3)
    assert await claim_job(engine, "b", 60, station_ids=[STATION]) is None


async def test_failed_job_is_retried_until_max_attempts(engine: AsyncEngine) -> None:
    await enqueue_jobs(engine, "archive", STATION, days(1))
    first = await claim_job(engine, "a", 60, station_ids=[STATION], max_attempts=2)
    assert first is not None
    assert await fail_job(engine, first.id, "a", "boom")
    assert await status_of(engine, first.id) == ("failed", "boom")
    second = await claim_job(engine, "a", 60, station_ids=[STATION], max_attempts=2)
    assert second is not None and second.attempts == 2
    assert await fail_job(engine, second.id, "a", "boom again")
    assert await claim_job(engine, "a", 60, station_ids=[STATION], max_attempts=2) is None
