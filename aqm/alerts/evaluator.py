"""Evaluate alert rules against hourly rollups and save the resulting state."""

from collections.abc import Sequence
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

from sqlalchemy import Row, text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from aqm.alerts.state import AlertState, Event, Status, ThresholdRule, step, step_stale
from aqm.analytics.rollups import rebuild_dirty

LOOKBACK = timedelta(hours=24)
HORIZON = timedelta(days=30)
SAMPLES_PER_HOUR = 4

SELECT_RULES = """
SELECT r.id AS rule_id, s.id AS station_id, r.kind, r.parameter, r.threshold, r.clear_below,
    r.min_duration_hours, r.clear_hours, r.cooldown_hours, r.max_age_hours
FROM alert_rules r
JOIN stations s ON r.station_id IS NULL OR s.id = r.station_id
WHERE r.enabled
  AND (CAST(:rule_ids AS bigint[]) IS NULL OR r.id = ANY(CAST(:rule_ids AS bigint[])))
ORDER BY r.id, s.id
"""

CREATE_STATE = """
INSERT INTO alert_state (rule_id, station_id) VALUES (:rule_id, :station_id)
ON CONFLICT DO NOTHING
"""

# The row lock makes a second evaluator wait, then see the updated state.
LOCK_STATE = """
SELECT status, since, streak, last_hour, resolved_at FROM alert_state
WHERE rule_id = :rule_id AND station_id = :station_id
FOR UPDATE
"""

SAVE_STATE = """
UPDATE alert_state
SET status = :status, since = :since, streak = :streak, last_hour = :last_hour,
    resolved_at = :resolved_at, last_value = COALESCE(:last_value, last_value)
WHERE rule_id = :rule_id AND station_id = :station_id
"""

# An hour is closed once it is full or a newer hour exists.
CLOSED_HOURS = """
SELECT hour_ts, avg FROM (
    SELECT DISTINCT ON (h.hour_ts) h.hour_ts, h.avg, h.n_samples,
        max(h.hour_ts) OVER () AS newest
    FROM hourly_rollups h
    JOIN station_parameters sp ON sp.id = h.station_parameter_id
    WHERE sp.station_id = :station_id AND sp.parameter = :parameter AND h.hour_ts >= :floor
    ORDER BY h.hour_ts, sp.id DESC
) hours
WHERE n_samples >= :full OR hour_ts < newest
ORDER BY hour_ts
"""

LAST_SEEN = """
SELECT max(r.ts) FROM readings r
JOIN station_parameters sp ON sp.id = r.station_parameter_id
WHERE sp.station_id = :station_id AND r.ts > :horizon AND r.ts <= :now
"""


@dataclass(frozen=True, slots=True)
class Alert:
    rule_id: int
    station_id: int
    event: Event
    since: datetime | None
    value: Decimal | None


async def _evaluate_one(conn: AsyncConnection, rule: Row[Any], now: datetime) -> list[Alert]:
    key = {"rule_id": rule.rule_id, "station_id": rule.station_id}
    await conn.execute(text(CREATE_STATE), key)
    saved = (await conn.execute(text(LOCK_STATE), key)).one()
    state = AlertState(
        Status(saved.status), saved.since, saved.streak, saved.last_hour, saved.resolved_at
    )
    alerts: list[Alert] = []
    value: Decimal | None = None

    if rule.kind == "stale":
        horizon = now - HORIZON
        params = {"station_id": rule.station_id, "horizon": horizon, "now": now}
        last_seen = (await conn.execute(text(LAST_SEEN), params)).scalar_one() or horizon
        state, event = step_stale(state, now, last_seen, timedelta(hours=rule.max_age_hours))
        if event:
            alerts.append(Alert(rule.rule_id, rule.station_id, event, state.since, None))
    else:
        threshold = ThresholdRule(
            rule.threshold,
            rule.clear_below,
            rule.min_duration_hours,
            rule.clear_hours,
            rule.cooldown_hours,
        )
        hours = await conn.execute(
            text(CLOSED_HOURS),
            {
                "station_id": rule.station_id,
                "parameter": rule.parameter,
                "floor": now - LOOKBACK,
                "full": SAMPLES_PER_HOUR,
            },
        )
        for hour, avg in hours.all():
            state, event = step(threshold, state, hour, avg)
            value = avg
            if event:
                alerts.append(Alert(rule.rule_id, rule.station_id, event, state.since, avg))

    await conn.execute(text(SAVE_STATE), {**key, **asdict(state), "last_value": value})
    return alerts


async def evaluate_rules(
    conn: AsyncConnection, now: datetime, rule_ids: Sequence[int] | None = None
) -> list[Alert]:
    """Apply every enabled rule in the caller's transaction."""
    ids = None if rule_ids is None else list(rule_ids)
    rules = (await conn.execute(text(SELECT_RULES), {"rule_ids": ids})).all()
    alerts: list[Alert] = []
    for rule in rules:
        alerts += await _evaluate_one(conn, rule, now)
    return alerts


async def run_cycle(engine: AsyncEngine) -> list[Alert]:
    """Rebuild changed rollups, then evaluate all rules."""
    await rebuild_dirty(engine)
    async with engine.begin() as conn:
        return await evaluate_rules(conn, datetime.now(UTC))
