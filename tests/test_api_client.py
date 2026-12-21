from collections.abc import Callable
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import httpx
import pytest

from aqm.ingest.api_client import ApiError, OpenAQClient

START = datetime(2025, 6, 1, tzinfo=UTC)
END = datetime(2025, 6, 2, tzinfo=UTC)


class FakeBudget:
    def __init__(self) -> None:
        self.calls = 0
        self.blocked: list[float] = []

    async def acquire(self) -> None:
        self.calls += 1

    async def block_for(self, seconds: float) -> None:
        self.blocked.append(seconds)


def reading(minute: int, value: float | None) -> dict[str, Any]:
    return {
        "value": value,
        "parameter": {"name": "pm10", "units": "ug"},
        "period": {
            "datetimeFrom": {"utc": f"2025-06-01T00:{minute - 15:02d}:00Z"},
            "datetimeTo": {"utc": f"2025-06-01T00:{minute:02d}:00Z"},
        },
    }


def make_client(
    handler: Callable[[httpx.Request], httpx.Response],
    budget: FakeBudget,
    sleeps: list[float],
) -> OpenAQClient:
    async def sleep(seconds: float) -> None:
        sleeps.append(seconds)

    http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return OpenAQClient(http, budget, sleep=sleep, page_size=2)


async def test_pages_are_followed_and_rows_use_period_end() -> None:
    pages = {"1": [reading(15, 10.1), reading(30, None)], "2": [reading(45, 12.0)]}

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"results": pages[request.url.params["page"]]})

    budget = FakeBudget()
    rows = await make_client(handler, budget, []).measurements(999001, 10, START, END)
    assert [(r.ts.minute, r.value) for r in rows] == [(15, Decimal("10.1")), (45, Decimal("12.0"))]
    assert budget.calls == 2


async def test_429_blocks_the_shared_budget_then_retries() -> None:
    replies = [
        httpx.Response(429, headers={"x-ratelimit-reset": "42"}),
        httpx.Response(200, json={"results": []}),
    ]
    budget = FakeBudget()
    client = make_client(lambda _: replies.pop(0), budget, [])
    assert await client.measurements(999001, 10, START, END) == []
    assert (budget.calls, budget.blocked) == (2, [42.0])


async def test_last_remaining_call_blocks_before_a_429() -> None:
    headers = {"x-ratelimit-remaining": "0", "x-ratelimit-reset": "30"}
    budget = FakeBudget()
    client = make_client(
        lambda _: httpx.Response(200, headers=headers, json={"results": []}), budget, []
    )
    await client.sensors(999001)
    assert budget.blocked == [30.0]


async def test_server_errors_are_retried_with_backoff_then_raised() -> None:
    budget = FakeBudget()
    sleeps: list[float] = []
    client = make_client(lambda _: httpx.Response(503), budget, sleeps)
    with pytest.raises(ApiError, match="503"):
        await client.sensors(999001)
    assert (budget.calls, sleeps) == (4, [1.0, 2.0, 4.0])


async def test_auth_error_is_not_retried() -> None:
    budget = FakeBudget()
    client = make_client(lambda _: httpx.Response(401), budget, [])
    with pytest.raises(httpx.HTTPStatusError):
        await client.sensors(999001)
    assert budget.calls == 1
