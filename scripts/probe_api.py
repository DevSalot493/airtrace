"""One-off probe of the OpenAQ v3 API: fields, timestamp meaning, freshness, limit headers."""

import asyncio
import json
import os
from datetime import UTC, datetime, time, timedelta
from typing import Any

import httpx
from sqlalchemy import text

from aqm.cli import make_engine

API = "https://api.openaq.org/v3"
STATION = 5631

PICK_SERIES = """
SELECT DISTINCT ON (sp.parameter)
    sp.id AS series_id, sp.parameter, sp.units, a.openaq_sensor_id AS sensor_id
FROM station_parameters sp
JOIN sensor_aliases a ON a.station_parameter_id = sp.id
WHERE sp.station_id = :station AND sp.parameter IN ('pm10', 'pm25')
ORDER BY sp.parameter, a.openaq_sensor_id DESC
"""
LATEST = "SELECT max(ts) FROM readings WHERE station_parameter_id = :id"
STORED = """
SELECT ts, value FROM readings
WHERE station_parameter_id = :id AND ts BETWEEN :lo AND :hi
"""


async def get(
    client: httpx.AsyncClient, path: str, params: dict[str, str] | None = None
) -> dict[str, Any]:
    resp = await client.get(API + path, params=params)
    limits = {k: v for k, v in resp.headers.items() if "ratelimit" in k.lower()}
    print(f"GET {path} -> {resp.status_code} {limits}")
    resp.raise_for_status()
    body: dict[str, Any] = resp.json()
    return body


def iso(moment: datetime) -> str:
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


async def main() -> None:
    engine = make_engine()
    key = os.environ["OPENAQ_API_KEY"]
    async with httpx.AsyncClient(timeout=60, headers={"X-API-Key": key}) as client:
        sensors = await get(client, f"/locations/{STATION}/sensors")
        for s in sensors["results"]:
            last = (s.get("datetimeLast") or {}).get("utc")
            units = ascii(s["parameter"]["units"])
            print(f"  sensor {s['id']} {s['parameter']['name']} {units} last={last}")

        async with engine.connect() as conn:
            picked = (await conn.execute(text(PICK_SERIES), {"station": STATION})).all()
            for series_id, parameter, units, sensor_id in picked:
                latest = (await conn.execute(text(LATEST), {"id": series_id})).scalar_one()
                day = (latest - timedelta(days=1)).astimezone(UTC).date()
                lo = datetime.combine(day, time(), UTC)
                hi = lo + timedelta(days=1)
                print(f"\n{parameter} sensor={sensor_id} db_units={ascii(units)} day={day}")

                path = f"/sensors/{sensor_id}/measurements"
                window = {"datetime_from": iso(lo), "datetime_to": iso(hi), "limit": "1000"}
                body = await get(client, path, window)
                results = body["results"]
                print("meta:", body["meta"])
                if not results:
                    print("no API rows for this day")
                    continue
                print("sample:", json.dumps(results[0], indent=1))

                bounds = {
                    "id": series_id,
                    "lo": lo - timedelta(days=1),
                    "hi": hi + timedelta(days=1),
                }
                rows = (await conn.execute(text(STORED), bounds)).all()
                stored = {ts: float(value) for ts, value in rows}
                for field in ("datetimeFrom", "datetimeTo"):
                    same_ts = same_value = 0
                    for m in results:
                        ts = datetime.fromisoformat(m["period"][field]["utc"])
                        if ts in stored:
                            same_ts += 1
                            same_value += abs(stored[ts] - float(m["value"])) < 0.001
                    print(
                        f"{field}: api_rows={len(results)} same_ts={same_ts} "
                        f"same_value={same_value}"
                    )

                now = datetime.now(UTC)
                recent = {
                    "datetime_from": iso(now - timedelta(days=4)),
                    "datetime_to": iso(now),
                    "limit": "1000",
                }
                tail = (await get(client, path, recent))["results"]
                if tail:
                    ends = [datetime.fromisoformat(m["period"]["datetimeTo"]["utc"]) for m in tail]
                    lag = (now - max(ends)).total_seconds() / 3600
                    print(f"recent rows={len(tail)} first={ends[0]} last={ends[-1]}")
                    print(f"newest reading is {lag:.1f}h old")
                else:
                    print("no rows in the last 4 days")
    await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
