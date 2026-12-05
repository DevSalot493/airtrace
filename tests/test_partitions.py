from datetime import date

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from aqm.core.partitions import ensure_readings_partitions, months_between


def test_months_between_crosses_year() -> None:
    assert months_between(date(2025, 11, 20), date(2026, 2, 3)) == [
        date(2025, 11, 1),
        date(2025, 12, 1),
        date(2026, 1, 1),
        date(2026, 2, 1),
    ]


def test_months_between_rejects_reversed_range() -> None:
    with pytest.raises(ValueError):
        months_between(date(2026, 2, 1), date(2025, 1, 1))


async def _seed_series(conn: AsyncConnection) -> int:
    await conn.execute(text("INSERT INTO stations (id, name) VALUES (999001, 'test')"))
    result = await conn.execute(
        text(
            "INSERT INTO station_parameters (station_id, parameter, units) "
            "VALUES (999001, 'pm25', 'ug/m3') RETURNING id"
        )
    )
    return int(result.scalar_one())


async def test_migration_created_120_partitions(conn: AsyncConnection) -> None:
    result = await conn.execute(
        text("SELECT count(*) FROM pg_inherits WHERE inhparent = 'readings'::regclass")
    )
    assert result.scalar_one() == 120


async def test_row_lands_in_correct_partition(conn: AsyncConnection) -> None:
    sp_id = await _seed_series(conn)
    # 03:00 IST on 1 Jan 2026 is 21:30 UTC on 31 Dec 2025 -> December partition
    await conn.execute(
        text(
            "INSERT INTO readings (station_parameter_id, ts, value, source) "
            "VALUES (:sp, '2026-01-01T03:00:00+05:30', 1, 'archive')"
        ),
        {"sp": sp_id},
    )
    result = await conn.execute(
        text("SELECT tableoid::regclass::text FROM readings WHERE station_parameter_id = :sp"),
        {"sp": sp_id},
    )
    assert result.scalar_one() == "readings_2025_12"


async def test_row_outside_range_fails(conn: AsyncConnection) -> None:
    sp_id = await _seed_series(conn)
    with pytest.raises(Exception, match="no partition"):
        await conn.execute(
            text(
                "INSERT INTO readings (station_parameter_id, ts, value, source) "
                "VALUES (:sp, '2040-01-01T00:00:00+00:00', 1, 'archive')"
            ),
            {"sp": sp_id},
        )


async def test_ensure_partitions_creates_and_is_idempotent(conn: AsyncConnection) -> None:
    first = await ensure_readings_partitions(conn, date(2028, 1, 15), date(2028, 3, 1))
    second = await ensure_readings_partitions(conn, date(2028, 1, 15), date(2028, 3, 1))
    assert first == second == ["readings_2028_01", "readings_2028_02", "readings_2028_03"]
    result = await conn.execute(
        text("SELECT count(*) FROM pg_inherits WHERE inhparent = 'readings'::regclass")
    )
    assert result.scalar_one() == 123
