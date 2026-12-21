from datetime import UTC, date, datetime
from decimal import Decimal

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from aqm.ingest.loader import load_api_rows, load_archive_day
from aqm.ingest.parser import ArchiveRow

STATION = 999001
DAY = date(2025, 6, 1)
UG = "µg/m³"


def make_row(sensor: int, parameter: str, units: str, hour: int, value: str) -> ArchiveRow:
    return ArchiveRow(
        location_id=STATION,
        sensors_id=sensor,
        ts=datetime(2025, 6, 1, hour, tzinfo=UTC),
        parameter=parameter,
        units=units,
        value=Decimal(value),
    )


async def seed_station(conn: AsyncConnection) -> None:
    await conn.execute(
        text("INSERT INTO stations (id, name) VALUES (:id, 'Test station')"), {"id": STATION}
    )


async def scalar(conn: AsyncConnection, sql: str) -> int:
    return int((await conn.execute(text(sql))).scalar_one())


READINGS_COUNT = f"""
SELECT count(*) FROM readings r
JOIN station_parameters sp ON sp.id = r.station_parameter_id
WHERE sp.station_id = {STATION}
"""
SCOPED = f"""
FROM readings r
JOIN station_parameters sp ON sp.id = r.station_parameter_id
WHERE sp.station_id = {STATION}
"""


async def test_replay_five_times_leaves_one_row_per_key(conn: AsyncConnection) -> None:
    await seed_station(conn)
    rows = [make_row(10, "pm10", UG, h, "50") for h in range(3)]
    rows += [make_row(11, "pm25", UG, h, "30") for h in range(3)]
    for _ in range(5):
        await load_archive_day(conn, STATION, DAY, rows)
    assert await scalar(conn, READINGS_COUNT) == 6
    jobs = (
        await conn.execute(
            text(
                "SELECT count(*), max(attempts), max(status) FROM ingestion_jobs "
                f"WHERE station_id = {STATION}"
            )
        )
    ).one()
    assert tuple(jobs) == (1, 5, "done")


async def test_archive_overwrites_api_value_without_double_count(conn: AsyncConnection) -> None:
    await seed_station(conn)
    await load_archive_day(conn, STATION, DAY, [make_row(10, "pm10", UG, 0, "50")])
    await conn.execute(
        text(
            "UPDATE readings SET source = 'api', value = 1 WHERE station_parameter_id IN "
            f"(SELECT id FROM station_parameters WHERE station_id = {STATION})"
        )
    )
    await load_archive_day(conn, STATION, DAY, [make_row(10, "pm10", UG, 0, "50")])
    value, source = (await conn.execute(text(f"SELECT r.value, r.source {SCOPED}"))).one()
    assert (value, source) == (Decimal("50"), "archive")
    assert await scalar(conn, READINGS_COUNT) == 1


async def test_patched_archive_value_replaces_old_one(conn: AsyncConnection) -> None:
    await seed_station(conn)
    await load_archive_day(conn, STATION, DAY, [make_row(10, "pm10", UG, 0, "50")])
    await load_archive_day(conn, STATION, DAY, [make_row(10, "pm10", UG, 0, "55")])
    assert await scalar(conn, f"SELECT r.value {SCOPED}") == 55
    assert await scalar(conn, READINGS_COUNT) == 1


async def test_duplicate_key_keeps_highest_sensor_id(conn: AsyncConnection) -> None:
    await seed_station(conn)
    # Highest sensor id comes first in the file, so the result cannot depend on row order.
    rows = [make_row(11, "pm10", UG, 0, "60"), make_row(10, "pm10", UG, 0, "50")]
    result = await load_archive_day(conn, STATION, DAY, rows)
    assert result.duplicates_in_file == 1
    assert await scalar(conn, READINGS_COUNT) == 1
    assert await scalar(conn, f"SELECT r.value {SCOPED}") == 60


async def test_sensor_id_change_maps_to_same_series(conn: AsyncConnection) -> None:
    await seed_station(conn)
    await load_archive_day(conn, STATION, DAY, [make_row(10, "pm10", UG, 0, "50")])
    await load_archive_day(conn, STATION, DAY, [make_row(20, "pm10", UG, 1, "52")])
    assert (
        await scalar(conn, f"SELECT count(*) FROM station_parameters WHERE station_id = {STATION}")
        == 1
    )
    assert (
        await scalar(conn, "SELECT count(*) FROM sensor_aliases WHERE openaq_sensor_id IN (10, 20)")
        == 2
    )


async def test_units_change_makes_separate_series(conn: AsyncConnection) -> None:
    await seed_station(conn)
    rows = [make_row(10, "co", "ppb", 0, "400"), make_row(11, "co", UG, 1, "460")]
    await load_archive_day(conn, STATION, DAY, rows)
    assert (
        await scalar(conn, f"SELECT count(*) FROM station_parameters WHERE station_id = {STATION}")
        == 2
    )


async def test_wrong_station_is_rejected(conn: AsyncConnection) -> None:
    await seed_station(conn)
    bad = ArchiveRow(
        location_id=123,
        sensors_id=1,
        ts=datetime(2025, 6, 1, tzinfo=UTC),
        parameter="pm10",
        units=UG,
        value=Decimal("1"),
    )
    with pytest.raises(ValueError, match="location ids"):
        await load_archive_day(conn, STATION, DAY, [bad])


async def test_api_value_never_overwrites_archive(conn: AsyncConnection) -> None:
    await seed_station(conn)
    await load_archive_day(conn, STATION, DAY, [make_row(10, "pm10", UG, 0, "50")])
    assert await load_api_rows(conn, STATION, [make_row(10, "pm10", UG, 0, "99")]) == 0
    value, source = (await conn.execute(text(f"SELECT r.value, r.source {SCOPED}"))).one()
    assert (value, source) == (Decimal("50"), "archive")


async def test_api_revision_updates_api_row_once(conn: AsyncConnection) -> None:
    await seed_station(conn)
    assert await load_api_rows(conn, STATION, [make_row(10, "pm10", UG, 0, "50")]) == 1
    assert await load_api_rows(conn, STATION, [make_row(10, "pm10", UG, 0, "50")]) == 0
    assert await load_api_rows(conn, STATION, [make_row(10, "pm10", UG, 0, "55")]) == 1
    assert await scalar(conn, f"SELECT r.value {SCOPED}") == 55
    assert await scalar(conn, READINGS_COUNT) == 1


async def test_archive_replaces_api_row_without_double_count(conn: AsyncConnection) -> None:
    await seed_station(conn)
    await load_api_rows(conn, STATION, [make_row(10, "pm10", UG, 0, "1")])
    await load_archive_day(conn, STATION, DAY, [make_row(10, "pm10", UG, 0, "50")])
    value, source = (await conn.execute(text(f"SELECT r.value, r.source {SCOPED}"))).one()
    assert (value, source) == (Decimal("50"), "archive")
    assert await scalar(conn, READINGS_COUNT) == 1
