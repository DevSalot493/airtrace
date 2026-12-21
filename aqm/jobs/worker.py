"""Worker: claim a job, run its handler while renewing the lease, record the outcome."""

import asyncio
from collections.abc import Awaitable, Callable, Mapping, Sequence
from pathlib import Path

import httpx
from sqlalchemy.ext.asyncio import AsyncEngine

from aqm.ingest.downloader import download, list_files
from aqm.ingest.loader import load_archive_day
from aqm.ingest.parser import parse_file
from aqm.jobs.claim import ClaimedJob, claim_job, fail_job, finish_job, renew_lease

Handler = Callable[[ClaimedJob], Awaitable[None]]


async def _renew_until_lost(
    engine: AsyncEngine, job_id: int, worker: str, lease_seconds: float
) -> None:
    """Renew every third of the lease. Returns when a renewal matches no row (lease lost)."""
    while True:
        await asyncio.sleep(lease_seconds / 3)
        if not await renew_lease(engine, job_id, worker, lease_seconds):
            return


async def run_job(
    engine: AsyncEngine, worker: str, job: ClaimedJob, handler: Handler, lease_seconds: float
) -> str:
    """Run one claimed job. Returns 'done', 'failed' or 'lost' (lease taken by someone else)."""
    task: asyncio.Future[None] = asyncio.ensure_future(handler(job))
    renewer = asyncio.create_task(_renew_until_lost(engine, job.id, worker, lease_seconds))
    await asyncio.wait({task, renewer}, return_when=asyncio.FIRST_COMPLETED)

    if task.done():
        renewer.cancel()
        await asyncio.gather(renewer, return_exceptions=True)
        exc = task.exception()
        if exc is None:
            await finish_job(engine, job.id, worker)
            return "done"
        await fail_job(engine, job.id, worker, f"{type(exc).__name__}: {exc}")
        return "failed"

    # The renewer stopped first: the lease is gone, so stop the handler. Whoever holds the
    # job now owns its outcome; our finish/fail calls would match no row anyway.
    task.cancel()
    await asyncio.gather(task, renewer, return_exceptions=True)
    return "lost"


async def worker_loop(
    engine: AsyncEngine,
    worker: str,
    handler: Handler,
    *,
    lease_seconds: float = 60.0,
    poll_seconds: float = 2.0,
    kind: str | None = None,
    station_ids: Sequence[int] | None = None,
    exit_when_idle: bool = False,
) -> int:
    """Claim and run jobs one at a time. Returns how many jobs this worker handled."""
    handled = 0
    while True:
        job = await claim_job(engine, worker, lease_seconds, kind=kind, station_ids=station_ids)
        if job is None:
            if exit_when_idle:
                return handled
            await asyncio.sleep(poll_seconds)
            continue
        outcome = await run_job(engine, worker, job, handler, lease_seconds)
        handled += 1
        print(f"{worker}: job {job.id} ({job.station_id} {job.day}) {outcome}")


def archive_handler(engine: AsyncEngine, client: httpx.AsyncClient, data_dir: Path) -> Handler:
    """Handler for kind='archive' jobs: download one station-day file, parse, load."""

    async def handle(job: ClaimedJob) -> None:
        found = await list_files(client, job.station_id, job.day, job.day)
        if not found:
            raise FileNotFoundError(f"no archive file for {job.station_id} {job.day}")
        path = await download(client, found[0], data_dir)
        rows = list(parse_file(path))
        async with engine.begin() as conn:
            await load_archive_day(conn, job.station_id, job.day, rows, track_job=False)

    return handle


def by_kind(handlers: Mapping[str, Handler]) -> Handler:
    """Route each claimed job to the handler for its kind."""

    async def handle(job: ClaimedJob) -> None:
        await handlers[job.kind](job)

    return handle
