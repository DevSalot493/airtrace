import asyncio
import os
import sys
import time
from collections.abc import AsyncIterator
from datetime import date, timedelta
from pathlib import Path

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from aqm.jobs.claim import ClaimedJob, claim_job, enqueue_jobs
from aqm.jobs.worker import run_job, worker_loop

STATION = 999003
FIRST_DAY = date(2020, 1, 1)
ROOT = Path(__file__).resolve().parents[1]

# Runs in a separate process: claim a job, then run it with the real lease-renewing runner.
# argv: station id, lease seconds.
CHILD = """
import asyncio, os, sys
from sqlalchemy.ext.asyncio import create_async_engine
from aqm.jobs.claim import claim_job
from aqm.jobs.worker import run_job

station, lease = int(sys.argv[1]), float(sys.argv[2])

async def hang(job):
    print("started", flush=True)
    await asyncio.sleep(3600)

async def main():
    engine = create_async_engine(os.environ["DATABASE_URL"])
    job = await claim_job(engine, "victim", lease, station_ids=[station])
    assert job is not None
    await run_job(engine, "victim", job, hang, lease)

asyncio.run(main())
"""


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
            text("INSERT INTO stations (id, name) VALUES (:s, 'worker test')"), {"s": STATION}
        )
    try:
        yield eng
    finally:
        await clean(eng)
        await eng.dispose()


async def state(engine: AsyncEngine, job_id: int) -> tuple[str, str | None, str | None]:
    """(status, last_error, locked_by)"""
    async with engine.connect() as conn:
        row = (
            await conn.execute(
                text("SELECT status, last_error, locked_by FROM ingestion_jobs WHERE id = :i"),
                {"i": job_id},
            )
        ).one()
    return row[0], row[1], row[2]


async def claim_one(engine: AsyncEngine, worker: str, lease: float) -> ClaimedJob:
    job = await claim_job(engine, worker, lease, station_ids=[STATION])
    assert job is not None
    return job


async def test_long_handler_keeps_its_lease(engine: AsyncEngine) -> None:
    await enqueue_jobs(engine, "archive", STATION, days(1))
    job = await claim_one(engine, "a", 3)

    async def slow(_: ClaimedJob) -> None:
        await asyncio.sleep(7)

    run = asyncio.create_task(run_job(engine, "a", job, slow, 3))
    await asyncio.sleep(5)
    assert await claim_job(engine, "b", 60, station_ids=[STATION]) is None
    assert await run == "done"
    assert (await state(engine, job.id))[0] == "done"


async def test_lost_lease_cancels_handler_and_keeps_new_owner(engine: AsyncEngine) -> None:
    await enqueue_jobs(engine, "archive", STATION, days(1))
    job = await claim_one(engine, "a", 1.5)
    cancelled = asyncio.Event()

    async def hang(_: ClaimedJob) -> None:
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            cancelled.set()
            raise

    run = asyncio.create_task(run_job(engine, "a", job, hang, 1.5))
    await asyncio.sleep(0.2)
    async with engine.begin() as conn:
        await conn.execute(
            text("UPDATE ingestion_jobs SET locked_by = 'thief' WHERE id = :i"), {"i": job.id}
        )
    assert await asyncio.wait_for(run, 5) == "lost"
    assert cancelled.is_set()
    assert await state(engine, job.id) == ("running", None, "thief")


async def test_handler_error_marks_job_failed(engine: AsyncEngine) -> None:
    await enqueue_jobs(engine, "archive", STATION, days(1))
    job = await claim_one(engine, "a", 30)

    async def bad(_: ClaimedJob) -> None:
        raise ValueError("bad file")

    assert await run_job(engine, "a", job, bad, 30) == "failed"
    status, error, locked_by = await state(engine, job.id)
    assert status == "failed" and error == "ValueError: bad file" and locked_by is None


async def test_two_worker_loops_handle_each_job_once(engine: AsyncEngine) -> None:
    await enqueue_jobs(engine, "archive", STATION, days(12))
    seen: list[int] = []

    async def record(job: ClaimedJob) -> None:
        seen.append(job.id)
        await asyncio.sleep(0.05)

    counts = await asyncio.gather(
        *(
            worker_loop(
                engine,
                f"w{i}",
                record,
                lease_seconds=30,
                poll_seconds=0.1,
                station_ids=[STATION],
                exit_when_idle=True,
            )
            for i in range(2)
        )
    )
    assert sum(counts) == 12
    assert len(seen) == 12 and len(set(seen)) == 12
    async with engine.connect() as conn:
        done = (
            await conn.execute(
                text("SELECT count(*) FROM ingestion_jobs WHERE station_id = :s AND status='done'"),
                {"s": STATION},
            )
        ).scalar_one()
    assert done == 12


async def test_killed_worker_job_is_reclaimed_after_lease(engine: AsyncEngine) -> None:
    lease = 3.0
    await enqueue_jobs(engine, "archive", STATION, days(1))
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-c",
        CHILD,
        str(STATION),
        str(lease),
        cwd=ROOT,
        stdout=asyncio.subprocess.PIPE,
    )
    try:
        assert proc.stdout is not None
        line = await asyncio.wait_for(proc.stdout.readline(), 30)
        assert line.strip() == b"started"
        await asyncio.sleep(1.5)  # let the child renew at least once
        proc.kill()
        killed_at = time.monotonic()
        await proc.wait()

        rescued: ClaimedJob | None = None
        first_try = True
        while rescued is None:
            rescued = await claim_job(engine, "rescuer", 60, station_ids=[STATION])
            if first_try:
                assert rescued is None, "lease must still protect the job right after the kill"
                first_try = False
            if time.monotonic() - killed_at > lease + 10:
                pytest.fail("job was never reclaimed")
            await asyncio.sleep(0.1)
        recovery = time.monotonic() - killed_at
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()

    print(f"\nrecovery_seconds={recovery:.2f} (lease={lease}s)")
    assert rescued.attempts == 2
    assert 1.0 < recovery < lease + 1.5
