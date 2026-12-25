"""Alert state machine. Pure functions: no database and no clock."""

from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from decimal import Decimal
from enum import StrEnum

HOUR = timedelta(hours=1)


class Status(StrEnum):
    OK = "ok"
    PENDING = "pending"
    FIRING = "firing"
    RESOLVED = "resolved"


class Event(StrEnum):
    FIRED = "fired"
    RESOLVED = "resolved"


@dataclass(frozen=True, slots=True)
class ThresholdRule:
    threshold: Decimal
    clear_below: Decimal
    min_duration_hours: int = 1
    clear_hours: int = 2
    cooldown_hours: int = 0

    def __post_init__(self) -> None:
        if self.clear_below > self.threshold:
            raise ValueError("clear_below must not exceed threshold")
        if self.min_duration_hours < 1 or self.clear_hours < 1:
            raise ValueError("durations must be at least 1 hour")


@dataclass(frozen=True, slots=True)
class AlertState:
    status: Status = Status.OK
    since: datetime | None = None  # start of the incident
    streak: int = 0  # hours above while pending, hours below while firing
    last_hour: datetime | None = None
    resolved_at: datetime | None = None


def step(
    rule: ThresholdRule, state: AlertState, hour: datetime, value: Decimal
) -> tuple[AlertState, Event | None]:
    """Apply one hourly average. Hours at or before the last one seen are ignored."""
    if state.last_hour is not None and hour <= state.last_hour:
        return state, None
    consecutive = state.last_hour is not None and hour - state.last_hour == HOUR

    if state.status is Status.FIRING:
        if value >= rule.clear_below:
            return replace(state, streak=0, last_hour=hour), None
        below = state.streak + 1 if consecutive else 1
        if below < rule.clear_hours:
            return replace(state, streak=below, last_hour=hour), None
        return AlertState(Status.RESOLVED, state.since, 0, hour, hour), Event.RESOLVED

    if value <= rule.threshold:
        return AlertState(last_hour=hour, resolved_at=state.resolved_at), None

    continuing = state.status is Status.PENDING and consecutive
    since = state.since if continuing else hour
    above = state.streak + 1 if continuing else 1
    cooled = state.resolved_at is None or hour - state.resolved_at >= timedelta(
        hours=rule.cooldown_hours
    )
    if above >= rule.min_duration_hours and cooled:
        return AlertState(Status.FIRING, since, 0, hour, state.resolved_at), Event.FIRED
    return AlertState(Status.PENDING, since, above, hour, state.resolved_at), None


def step_stale(
    state: AlertState, now: datetime, last_seen: datetime, max_age: timedelta
) -> tuple[AlertState, Event | None]:
    """Fire when a station has not reported within max_age; resolve when it reports again."""
    stale = now - last_seen > max_age
    if stale and state.status is not Status.FIRING:
        return AlertState(Status.FIRING, last_seen), Event.FIRED
    if stale:
        return state, None
    if state.status is Status.FIRING:
        return AlertState(Status.RESOLVED, state.since, resolved_at=now), Event.RESOLVED
    return AlertState(resolved_at=state.resolved_at), None
