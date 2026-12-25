"""Load parsed archive rows into Postgres: COPY to staging, then idempotent upsert."""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from aqm.ingest.parser import ArchiveRow

STAGING_COLUMNS = ["station_id", "sensors_id", "ts", "parameter", "units", "value"]

STAGING_DDL = """
CREATE TEMP TABLE IF NOT EXISTS staging_readings (
    station_id bigint NOT NULL,
    sensors_id bigint NOT NULL,
    ts timestamptz NOT NULL,
    parameter text NOT NULL,
    units text NOT NULL,
    value numeric NOT NULL
)
"""

UPSERT_PARAMETERS = """
INSERT INTO station_parameters (station_id, parameter, units)
SELECT DISTINCT station_id, parameter, units FROM staging_readings
ON CONFLICT ON CONSTRAINT uq_station_parameters_series DO NOTHING
"""

UPSERT_ALIASES = """
INSERT INTO sensor_aliases (openaq_sensor_id, station_parameter_id)
SELECT DISTINCT s.sensors_id, sp.id
FROM staging_readings s
JOIN station_parameters sp
  ON sp.station_id = s.station_id AND sp.parameter = s.parameter AND sp.units = s.units
ON CONFLICT (openaq_sensor_id) DO UPDATE
    SET station_parameter_id = EXCLUDED.station_parameter_id
    WHERE sensor_aliases.station_parameter_id <> EXCLUDED.station_parameter_id
"""

# Two sensors can report the same series and timestamp inside one file. One statement
# cannot touch a row twice, so keep one row per key: the highest sensor id wins. Profiling
# found no real duplicates (docs/architecture.md); this is a deterministic safety net.
UPSERT_READINGS = """
INSERT INTO readings (station_parameter_id, ts, value, source)
SELECT DISTINCT ON (sp.id, s.ts) sp.id, s.ts, s.value, 'archive'
FROM staging_readings s
JOIN station_parameters sp
  ON sp.station_id = s.station_id AND sp.parameter = s.parameter AND sp.units = s.units
ORDER BY sp.id, s.ts, s.sensors_id DESC
ON CONFLICT (station_parameter_id, ts) DO UPDATE
    SET value = EXCLUDED.value, source = 'archive', ingested_at = now()
    WHERE readings.value IS DISTINCT FROM EXCLUDED.value OR readings.source <> 'archive'
"""

START_JOB = """
INSERT INTO ingestion_jobs (kind, station_id, day, status, attempts)
VALUES ('archive', :station_id, :day, 'running', 1)
ON CONFLICT (kind, station_id, day) DO UPDATE
    SET status = 'running', attempts = ingestion_jobs.attempts + 1,
        last_error = NULL, updated_at = now()
"""

FINISH_JOB = """
UPDATE ingestion_jobs SET status = 'done', updated_at = now()
WHERE kind = 'archive' AND station_id = :station_id AND day = :day
"""

FAIL_JOB = """
INSERT INTO ingestion_jobs (kind, station_id, day, status, attempts, last_error)
VALUES ('archive', :station_id, :day, 'failed', 1, :error)
ON CONFLICT (kind, station_id, day) DO UPDATE
    SET status = 'failed', attempts = ingestion_jobs.attempts + 1,
        last_error = EXCLUDED.last_error, updated_at = now()
"""


@dataclass(frozen=True, slots=True)
class LoadResult:
    rows_in_file: int
    duplicates_in_file: int
    rows_written: int


async def load_archive_day(
    conn: AsyncConnection,
    station_id: int,
    day: date,
    rows: Sequence[ArchiveRow],
    *,
    track_job: bool = True,
) -> LoadResult:
    """Load one station-day. Safe to repeat: replays leave one row per key."""
    wrong = {r.location_id for r in rows} - {station_id}
    if wrong:
        raise ValueError(f"file for station {station_id} contains location ids {sorted(wrong)}")

    params = {"station_id": station_id, "day": day}
    if track_job:
        await conn.execute(text(START_JOB), params)

    keys = {(r.parameter, r.units, r.ts) for r in rows}
    written = await _stage_and_upsert(conn, station_id, rows, UPSERT_READINGS)

    if track_job:
        await conn.execute(text(FINISH_JOB), params)
    return LoadResult(
        rows_in_file=len(rows), duplicates_in_file=len(rows) - len(keys), rows_written=written
    )


async def mark_job_failed(conn: AsyncConnection, station_id: int, day: date, error: str) -> None:
    """Call in a fresh transaction after a failed load, so the failure is recorded."""
    await conn.execute(text(FAIL_JOB), {"station_id": station_id, "day": day, "error": error})


# API values are provisional: they never touch a row that came from the archive.
UPSERT_API_READINGS = """
INSERT INTO readings (station_parameter_id, ts, value, source)
SELECT DISTINCT ON (sp.id, s.ts) sp.id, s.ts, s.value, 'api'
FROM staging_readings s
JOIN station_parameters sp
  ON sp.station_id = s.station_id AND sp.parameter = s.parameter AND sp.units = s.units
ORDER BY sp.id, s.ts, s.sensors_id DESC
ON CONFLICT (station_parameter_id, ts) DO UPDATE
    SET value = EXCLUDED.value, ingested_at = now()
    WHERE readings.source = 'api' AND readings.value IS DISTINCT FROM EXCLUDED.value
"""


# DO UPDATE rather than DO NOTHING: it locks the queued row until this load commits, so a
# concurrent rebuild skips the hour instead of dequeuing it before the new value is visible.
MARK_DIRTY = """
WITH changed AS (
{upsert}
RETURNING station_parameter_id, ts
), marked AS (
    INSERT INTO dirty_hours (station_parameter_id, hour_ts)
    SELECT DISTINCT station_parameter_id,
        date_trunc('hour', ts - interval '1 microsecond', 'Asia/Kolkata')
    FROM changed
    ORDER BY 1, 2
    ON CONFLICT (station_parameter_id, hour_ts) DO UPDATE SET marked_at = now()
)
SELECT count(*) FROM changed
"""


async def _stage_and_upsert(
    conn: AsyncConnection, station_id: int, rows: Sequence[ArchiveRow], upsert_sql: str
) -> int:
    if not rows:
        return 0
    await conn.execute(text(STAGING_DDL))
    await conn.execute(text("TRUNCATE staging_readings"))
    raw = await conn.get_raw_connection()
    driver = raw.driver_connection
    assert driver is not None
    await driver.copy_records_to_table(
        "staging_readings",
        records=[(station_id, r.sensors_id, r.ts, r.parameter, r.units, r.value) for r in rows],
        columns=STAGING_COLUMNS,
    )
    await conn.execute(text(UPSERT_PARAMETERS))
    await conn.execute(text(UPSERT_ALIASES))
    result = await conn.execute(text(MARK_DIRTY.format(upsert=upsert_sql)))
    return int(result.scalar_one())


async def load_api_rows(conn: AsyncConnection, station_id: int, rows: Sequence[ArchiveRow]) -> int:
    """Upsert API readings for one station. Returns rows inserted or changed."""
    wrong = {r.location_id for r in rows} - {station_id}
    if wrong:
        raise ValueError(f"rows for station {station_id} contain location ids {sorted(wrong)}")
    return await _stage_and_upsert(conn, station_id, rows, UPSERT_API_READINGS)
