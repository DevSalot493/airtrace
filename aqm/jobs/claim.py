"""Job claiming with leases: SELECT ... FOR UPDATE SKIP LOCKED inside one UPDATE."""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

DEFAULT_MAX_ATTEMPTS = 5

ENQUEUE = """
INSERT INTO ingestion_jobs (kind, station_id, day)
SELECT CAST(:kind AS text), CAST(:station_id AS bigint), d
FROM unnest(CAST(:days AS date[])) AS d
ON CONFLICT (kind, station_id, day) DO NOTHING
"""

# A job is claimable if it is pending/failed, or running with an expired lease (its worker
# died or stalled). SKIP LOCKED makes competing workers pass over rows another worker is
# claiming right now, so each gets a different job instead of waiting.
CLAIM = """
WITH next AS (
    SELECT id FROM ingestion_jobs
    WHERE (status IN ('pending', 'failed') OR (status = 'running' AND lease_until < now()))
      AND attempts < :max_attempts
      AND (CAST(:kind AS text) IS NULL OR kind = :kind)
      AND (CAST(:station_ids AS bigint[]) IS NULL OR station_id = ANY(:station_ids))
    ORDER BY day, id
    LIMIT 1
    FOR UPDATE SKIP LOCKED
)
UPDATE ingestion_jobs j
SET status = 'running', attempts = j.attempts + 1, locked_by = :worker,
    lease_until = now() + make_interval(secs => CAST(:lease AS double precision)),
    updated_at = now()
FROM next
WHERE j.id = next.id
RETURNING j.id, j.kind, j.station_id, j.day, j.attempts
"""

RENEW = """
UPDATE ingestion_jobs
SET lease_until = now() + make_interval(secs => CAST(:lease AS double precision)),
    updated_at = now()
WHERE id = :id AND locked_by = :worker AND status = 'running'
"""

FINISH = """
UPDATE ingestion_jobs
SET status = 'done', locked_by = NULL, lease_until = NULL, last_error = NULL,
    updated_at = now()
WHERE id = :id AND locked_by = :worker AND status = 'running'
"""

FAIL = """
UPDATE ingestion_jobs
SET status = 'failed', locked_by = NULL, lease_until = NULL, last_error = :error,
    updated_at = now()
WHERE id = :id AND locked_by = :worker AND status = 'running'
"""


@dataclass(frozen=True, slots=True)
class ClaimedJob:
    id: int
    kind: str
    station_id: int
    day: date
    attempts: int


async def enqueue_jobs(
    engine: AsyncEngine, kind: str, station_id: int, days: Sequence[date]
) -> int:
    """Create pending jobs; existing (kind, station, day) rows are left alone."""
    async with engine.begin() as conn:
        result = await conn.execute(
            text(ENQUEUE), {"kind": kind, "station_id": station_id, "days": list(days)}
        )
    return result.rowcount


async def claim_job(
    engine: AsyncEngine,
    worker: str,
    lease_seconds: float,
    *,
    kind: str | None = None,
    station_ids: Sequence[int] | None = None,
    max_attempts: int = DEFAULT_MAX_ATTEMPTS,
) -> ClaimedJob | None:
    async with engine.begin() as conn:
        result = await conn.execute(
            text(CLAIM),
            {
                "worker": worker,
                "lease": lease_seconds,
                "kind": kind,
                "station_ids": list(station_ids) if station_ids is not None else None,
                "max_attempts": max_attempts,
            },
        )
        row = result.mappings().first()
    if row is None:
        return None
    return ClaimedJob(
        id=row["id"],
        kind=row["kind"],
        station_id=row["station_id"],
        day=row["day"],
        attempts=row["attempts"],
    )


async def renew_lease(engine: AsyncEngine, job_id: int, worker: str, lease_seconds: float) -> bool:
    """Extend the lease. False means the lease was lost (job reclaimed by another worker)."""
    async with engine.begin() as conn:
        result = await conn.execute(
            text(RENEW), {"id": job_id, "worker": worker, "lease": lease_seconds}
        )
    return result.rowcount == 1


async def finish_job(engine: AsyncEngine, job_id: int, worker: str) -> bool:
    async with engine.begin() as conn:
        result = await conn.execute(text(FINISH), {"id": job_id, "worker": worker})
    return result.rowcount == 1


async def fail_job(engine: AsyncEngine, job_id: int, worker: str, error: str) -> bool:
    async with engine.begin() as conn:
        result = await conn.execute(
            text(FAIL), {"id": job_id, "worker": worker, "error": error[:500]}
        )
    return result.rowcount == 1


# A poll repeats all day, so a finished or failed job is re-armed. Pending and running
# jobs are left alone, which keeps one poll per station at a time.
ENQUEUE_POLL = """
INSERT INTO ingestion_jobs (kind, station_id, day)
VALUES ('api', :station_id, :day)
ON CONFLICT (kind, station_id, day) DO UPDATE
    SET status = 'pending', attempts = 0, last_error = NULL, updated_at = now()
    WHERE ingestion_jobs.status IN ('done', 'failed')
"""


async def enqueue_poll_jobs(engine: AsyncEngine, station_ids: Sequence[int], day: date) -> int:
    """Create or re-arm one API poll job per station. Returns how many are newly pending."""
    armed = 0
    async with engine.begin() as conn:
        for station_id in station_ids:
            result = await conn.execute(text(ENQUEUE_POLL), {"station_id": station_id, "day": day})
            armed += result.rowcount
    return armed
