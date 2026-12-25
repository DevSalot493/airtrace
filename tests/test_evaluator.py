from datetime import UTC, datetime, timedelta

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from aqm.alerts.evaluator import evaluate_rules
from aqm.alerts.state import Event

STATION = 999003
NOW = datetime(2025, 6, 1, 12, tzinfo=UTC)


async def setup(conn: AsyncConnection, rule_columns: str, rule_values: str) -> tuple[int, int]:
    await conn.execute(text(f"INSERT INTO stations (id, name) VALUES ({STATION}, 'Test')"))
    series = await conn.execute(
        text(
            "INSERT INTO station_parameters (station_id, parameter, units) "
            f"VALUES ({STATION}, 'pm25', 'ug/m3') RETURNING id"
        )
    )
    rule = await conn.execute(
        text(
            f"INSERT INTO alert_rules (station_id, {rule_columns}) "
            f"VALUES ({STATION}, {rule_values}) RETURNING id"
        )
    )
    return int(series.scalar_one()), int(rule.scalar_one())


async def put_hour(conn: AsyncConnection, series: int, hour: int, samples: int) -> None:
    await conn.execute(
        text(
            "INSERT INTO hourly_rollups VALUES (:id, :hour, 100, 100, 100, :n) "
            "ON CONFLICT (station_parameter_id, hour_ts) DO UPDATE SET n_samples = :n"
        ),
        {"id": series, "hour": NOW.replace(hour=hour), "n": samples},
    )


async def events(conn: AsyncConnection, rule: int) -> list[Event]:
    return [a.event for a in await evaluate_rules(conn, NOW, [rule])]


THRESHOLD = ("kind, parameter, threshold, clear_below, min_duration_hours",)
THRESHOLD_VALUES = "'threshold', 'pm25', 90, 80, 2"


async def test_threshold_rule_fires_once(conn: AsyncConnection) -> None:
    series, rule = await setup(conn, THRESHOLD[0], THRESHOLD_VALUES)
    await put_hour(conn, series, 8, 4)
    await put_hour(conn, series, 9, 4)
    assert await events(conn, rule) == [Event.FIRED]
    assert await events(conn, rule) == []


async def test_open_hour_waits_until_full(conn: AsyncConnection) -> None:
    series, rule = await setup(conn, THRESHOLD[0], THRESHOLD_VALUES)
    await put_hour(conn, series, 8, 4)
    await put_hour(conn, series, 9, 2)
    assert await events(conn, rule) == []
    await put_hour(conn, series, 9, 4)
    assert await events(conn, rule) == [Event.FIRED]


async def test_stale_rule_fires_and_resolves(conn: AsyncConnection) -> None:
    series, rule = await setup(conn, "kind, max_age_hours", "'stale', 6")
    insert = text(
        "INSERT INTO readings (station_parameter_id, ts, value, source) VALUES (:id, :ts, 1, 'api')"
    )
    await conn.execute(insert, {"id": series, "ts": NOW - timedelta(hours=10)})
    assert await events(conn, rule) == [Event.FIRED]
    await conn.execute(insert, {"id": series, "ts": NOW - timedelta(hours=1)})
    assert await events(conn, rule) == [Event.RESOLVED]
