from datetime import UTC, date, datetime
from decimal import Decimal

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from aqm.analytics.rollups import rebuild_batch
from aqm.ingest.loader import load_archive_day
from aqm.ingest.parser import ArchiveRow

STATION = 999002
DAY = date(2025, 6, 1)
SERIES = f"(SELECT id FROM station_parameters WHERE station_id = {STATION})"


def row(hour: int, minute: int, value: str) -> ArchiveRow:
    return ArchiveRow(
        location_id=STATION,
        sensors_id=1,
        ts=datetime(2025, 6, 1, hour, minute, tzinfo=UTC),
        parameter="pm10",
        units="ug/m3",
        value=Decimal(value),
    )


async def load(conn: AsyncConnection, rows: list[ArchiveRow]) -> None:
    await conn.execute(
        text("INSERT INTO stations (id, name) VALUES (:id, 'Test') ON CONFLICT DO NOTHING"),
        {"id": STATION},
    )
    await load_archive_day(conn, STATION, DAY, rows)


async def dirty(conn: AsyncConnection) -> int:
    sql = f"SELECT count(*) FROM dirty_hours WHERE station_parameter_id IN {SERIES}"
    return int((await conn.execute(text(sql))).scalar_one())


async def test_rollup_matches_naive_query(conn: AsyncConnection) -> None:
    # 08:30 UTC is 14:00 IST, so it closes the 13:00 IST hour.
    await load(conn, [row(8, 15, "10"), row(8, 30, "20"), row(8, 45, "40")])
    assert await rebuild_batch(conn, station_id=STATION) == 2
    rollups = await conn.execute(
        text(
            "SELECT hour_ts, avg, min, max, n_samples FROM hourly_rollups "
            f"WHERE station_parameter_id IN {SERIES} ORDER BY hour_ts"
        )
    )
    naive = await conn.execute(
        text(
            "SELECT date_trunc('hour', ts - interval '1 microsecond', 'Asia/Kolkata') AS h, "
            "avg(value), min(value), max(value), count(*) FROM readings "
            f"WHERE station_parameter_id IN {SERIES} GROUP BY h ORDER BY h"
        )
    )
    got = [tuple(r) for r in rollups]
    assert got == [tuple(r) for r in naive]
    assert [r[4] for r in got] == [2, 1]


async def test_only_changed_hours_are_requeued(conn: AsyncConnection) -> None:
    rows = [row(8, 15, "10"), row(10, 15, "30")]
    await load(conn, rows)
    await rebuild_batch(conn, station_id=STATION)
    await load(conn, rows)
    assert await dirty(conn) == 0
    await load(conn, [row(10, 15, "50")])
    assert await dirty(conn) == 1
    assert await rebuild_batch(conn, station_id=STATION) == 1
    sql = f"SELECT max(avg) FROM hourly_rollups WHERE station_parameter_id IN {SERIES}"
    assert (await conn.execute(text(sql))).scalar_one() == 50
