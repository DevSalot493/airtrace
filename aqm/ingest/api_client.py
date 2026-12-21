"""OpenAQ v3 API client: budgeted calls, retries and pagination."""

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, Protocol

import httpx

from aqm.ingest.parser import ArchiveRow

API_URL = "https://api.openaq.org/v3"
PAGE_SIZE = 1000
MAX_PAGES = 50
ATTEMPTS = 4


class Budget(Protocol):
    async def acquire(self) -> None: ...

    async def block_for(self, seconds: float) -> None: ...


class ApiError(RuntimeError):
    """The API did not give a usable answer."""


@dataclass(frozen=True, slots=True)
class Sensor:
    id: int
    parameter: str
    units: str
    last_seen: datetime | None


def _utc(value: str) -> datetime:
    return datetime.fromisoformat(value).astimezone(UTC)


def _iso(moment: datetime) -> str:
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _reset_seconds(resp: httpx.Response) -> float:
    """x-ratelimit-reset is the number of seconds until the window resets."""
    try:
        return max(1.0, float(resp.headers["x-ratelimit-reset"]))
    except (KeyError, ValueError):
        return 60.0


class OpenAQClient:
    """The httpx client passed in must already send the X-API-Key header."""

    def __init__(
        self,
        http: httpx.AsyncClient,
        budget: Budget,
        *,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        page_size: int = PAGE_SIZE,
    ) -> None:
        self._http = http
        self._budget = budget
        self._sleep = sleep
        self._page_size = page_size

    async def _get(self, path: str, params: dict[str, str] | None = None) -> list[dict[str, Any]]:
        error = ""
        for attempt in range(ATTEMPTS):
            await self._budget.acquire()
            try:
                resp = await self._http.get(API_URL + path, params=params)
            except httpx.TransportError as exc:
                error = type(exc).__name__
            else:
                if resp.status_code == 429:
                    await self._budget.block_for(_reset_seconds(resp))
                    error = "HTTP 429"
                    continue
                if resp.headers.get("x-ratelimit-remaining") == "0":
                    await self._budget.block_for(_reset_seconds(resp))
                if resp.status_code < 500 and resp.status_code != 408:
                    resp.raise_for_status()
                    results: list[dict[str, Any]] = resp.json(parse_float=Decimal)["results"]
                    return results
                error = f"HTTP {resp.status_code}"
            if attempt < ATTEMPTS - 1:
                await self._sleep(2.0**attempt)
        raise ApiError(f"GET {path} failed after {ATTEMPTS} attempts: {error}")

    async def sensors(self, station_id: int) -> list[Sensor]:
        results = await self._get(f"/locations/{station_id}/sensors")
        return [
            Sensor(
                id=s["id"],
                parameter=s["parameter"]["name"].lower(),
                units=s["parameter"]["units"],
                last_seen=_utc(last["utc"]) if (last := s.get("datetimeLast")) else None,
            )
            for s in results
        ]

    async def measurements(
        self, station_id: int, sensor_id: int, start: datetime, end: datetime
    ) -> list[ArchiveRow]:
        """Raw readings, timestamped at the period end to match the archive."""
        rows: list[ArchiveRow] = []
        for page in range(1, MAX_PAGES + 1):
            params = {
                "datetime_from": _iso(start),
                "datetime_to": _iso(end),
                "limit": str(self._page_size),
                "page": str(page),
            }
            results = await self._get(f"/sensors/{sensor_id}/measurements", params)
            rows += [
                ArchiveRow(
                    location_id=station_id,
                    sensors_id=sensor_id,
                    ts=_utc(m["period"]["datetimeTo"]["utc"]),
                    parameter=m["parameter"]["name"].lower(),
                    units=m["parameter"]["units"],
                    value=Decimal(m["value"]),
                )
                for m in results
                if m["value"] is not None
            ]
            if len(results) < self._page_size:
                return rows
        raise ApiError(f"sensor {sensor_id}: more than {MAX_PAGES} pages")
