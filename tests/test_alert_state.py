from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from aqm.alerts.state import HOUR, AlertState, Event, Status, ThresholdRule, step, step_stale

T0 = datetime(2025, 6, 1, tzinfo=UTC)
RULE = ThresholdRule(Decimal(90), Decimal(80), min_duration_hours=2, clear_hours=2)


def run(values: list[int], rule: ThresholdRule = RULE) -> tuple[AlertState, list[Event]]:
    state, events = AlertState(), []
    for i, value in enumerate(values):
        state, event = step(rule, state, T0 + i * HOUR, Decimal(value))
        if event:
            events.append(event)
    return state, events


def test_fires_only_after_minimum_duration() -> None:
    assert run([100])[0].status is Status.PENDING
    state, events = run([100, 100])
    assert (state.status, state.since, events) == (Status.FIRING, T0, [Event.FIRED])


def test_one_hour_rule_fires_at_once() -> None:
    assert run([100], replace(RULE, min_duration_hours=1))[1] == [Event.FIRED]


def test_missing_hour_restarts_pending() -> None:
    state, _ = run([100])
    state, event = step(RULE, state, T0 + 2 * HOUR, Decimal(100))
    assert (state.status, state.since, event) == (Status.PENDING, T0 + 2 * HOUR, None)


def test_bouncing_values_do_not_resolve() -> None:
    state, events = run([100, 100, 85, 70, 85, 70])
    assert (state.status, events) == (Status.FIRING, [Event.FIRED])


def test_resolves_after_clear_hours_then_returns_to_ok() -> None:
    state, events = run([100, 100, 70, 70])
    assert (state.status, events) == (Status.RESOLVED, [Event.FIRED, Event.RESOLVED])
    assert step(RULE, state, T0 + 4 * HOUR, Decimal(70))[0].status is Status.OK


def test_already_seen_hour_is_ignored() -> None:
    state, _ = run([100, 100])
    assert step(RULE, state, T0 + HOUR, Decimal(0)) == (state, None)


def test_cooldown_delays_the_next_incident() -> None:
    rule = replace(RULE, cooldown_hours=6)
    state, events = run([100, 100, 70, 70] + [100] * 5, rule)
    assert (state.status, events) == (Status.PENDING, [Event.FIRED, Event.RESOLVED])
    assert step(rule, state, T0 + 9 * HOUR, Decimal(100))[1] is Event.FIRED


def test_stale_fires_once_and_resolves() -> None:
    limit = timedelta(hours=3)
    state, event = step_stale(AlertState(), T0 + 4 * HOUR, T0, limit)
    assert event is Event.FIRED
    assert step_stale(state, T0 + 5 * HOUR, T0, limit) == (state, None)
    _, event = step_stale(state, T0 + 5 * HOUR, T0 + 5 * HOUR, limit)
    assert event is Event.RESOLVED
