"""Rebuild hourly rollups for the hours queued in dirty_hours.

An hour is an IST clock hour labelled by its start. Reading timestamps mark the end of their
interval, so hour H covers H < ts <= H + 1h.
"""

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

CLAIM_DIRTY = """
DELETE FROM dirty_hours
WHERE (station_parameter_id, hour_ts) IN (
    SELECT d.station_parameter_id, d.hour_ts
    FROM dirty_hours d
    WHERE CAST(:station_id AS bigint) IS NULL
       OR d.station_parameter_id IN (
            SELECT id FROM station_parameters WHERE station_id = CAST(:station_id AS bigint))
    ORDER BY d.station_parameter_id, d.hour_ts
    LIMIT :batch
    FOR UPDATE SKIP LOCKED
)
RETURNING station_parameter_id, hour_ts
"""

UPSERT_ROLLUPS = """
INSERT INTO hourly_rollups (station_parameter_id, hour_ts, avg, min, max, n_samples)
SELECT d.id, d.hour_ts, avg(r.value), min(r.value), max(r.value), count(*)
FROM unnest(CAST(:ids AS integer[]), CAST(:hours AS timestamptz[])) AS d (id, hour_ts)
JOIN readings r
  ON r.station_parameter_id = d.id
 AND r.ts > d.hour_ts AND r.ts <= d.hour_ts + interval '1 hour'
GROUP BY d.id, d.hour_ts
ON CONFLICT (station_parameter_id, hour_ts) DO UPDATE
    SET avg = EXCLUDED.avg, min = EXCLUDED.min, max = EXCLUDED.max,
        n_samples = EXCLUDED.n_samples
"""


async def rebuild_batch(
    conn: AsyncConnection, batch: int = 5000, station_id: int | None = None
) -> int:
    """Rebuild up to `batch` dirty hours in the caller's transaction. Returns hours taken."""
    claimed = (
        await conn.execute(text(CLAIM_DIRTY), {"batch": batch, "station_id": station_id})
    ).all()
    if not claimed:
        return 0
    # A separate statement, so its snapshot includes every load committed before the claim.
    await conn.execute(
        text(UPSERT_ROLLUPS),
        {"ids": [row[0] for row in claimed], "hours": [row[1] for row in claimed]},
    )
    return len(claimed)


async def rebuild_dirty(engine: AsyncEngine, batch: int = 5000) -> int:
    """Drain the queue, one transaction per batch. Returns hours rebuilt."""
    total = 0
    while True:
        async with engine.begin() as conn:
            done = await rebuild_batch(conn, batch)
        if done == 0:
            return total
        total += done
