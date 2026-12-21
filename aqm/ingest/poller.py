"""API poller: fetch each live sensor's recent readings and store them as source 'api'."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from aqm.ingest.api_client import OpenAQClient, Sensor
from aqm.ingest.loader import load_api_rows
from aqm.ingest.parser import ArchiveRow
from aqm.jobs.claim import ClaimedJob
from aqm.jobs.worker import Handler

LOOKBACK = timedelta(days=5)  # covers the archive's lag of about 72h
OVERLAP = timedelta(hours=6)  # refetch a little to catch late readings

LATEST = """
SELECT sp.parameter, sp.units, max(r.ts) AS latest
FROM station_parameters sp
JOIN readings r ON r.station_parameter_id = sp.id
WHERE sp.station_id = :station_id AND r.ts >= :since
GROUP BY sp.parameter, sp.units
"""


@dataclass(frozen=True, slots=True)
class PollResult:
    sensors: int
    rows: int
    written: int


def plan_fetches(
    sensors: Sequence[Sensor], latest: Mapping[tuple[str, str], datetime], now: datetime
) -> list[tuple[Sensor, datetime]]:
    """Pick the sensors worth a call, each with the time to fetch from."""
    plan: list[tuple[Sensor, datetime]] = []
    for sensor in sensors:
        start = now - LOOKBACK
        newest = latest.get((sensor.parameter, sensor.units))
        if newest is not None:
            start = max(start, newest - OVERLAP)
        if sensor.last_seen is not None and sensor.last_seen > start:
            plan.append((sensor, start))
    return plan


async def poll_station(
    engine: AsyncEngine, api: OpenAQClient, station_id: int, now: datetime
) -> PollResult:
    async with engine.connect() as conn:
        found = await conn.execute(
            text(LATEST), {"station_id": station_id, "since": now - LOOKBACK}
        )
        latest = {(parameter, units): ts for parameter, units, ts in found}
    plan = plan_fetches(await api.sensors(station_id), latest, now)
    rows: list[ArchiveRow] = []
    for sensor, start in plan:
        rows += await api.measurements(station_id, sensor.id, start, now)
    # The transaction opens only after the network calls, so no locks are held while waiting.
    async with engine.begin() as conn:
        written = await load_api_rows(conn, station_id, rows)
    return PollResult(sensors=len(plan), rows=len(rows), written=written)


def poll_handler(engine: AsyncEngine, api: OpenAQClient) -> Handler:
    """Handler for kind='api' jobs."""

    async def handle(job: ClaimedJob) -> None:
        r = await poll_station(engine, api, job.station_id, datetime.now(UTC))
        print(f"  {job.station_id}: {r.sensors} sensors, {r.rows} rows, {r.written} written")

    return handle
