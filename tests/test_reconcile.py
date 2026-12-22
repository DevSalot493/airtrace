import gzip
from collections.abc import AsyncIterator
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from aqm.cli import make_engine
from aqm.ingest.loader import load_api_rows
from aqm.ingest.parser import ArchiveRow
from aqm.ingest.reconcile import reconcile_days

STATION = 999005
SENSOR = 9990050
DAY = date(2025, 6, 1)
KEY = f"records/csv.gz/locationid={STATION}/year=2025/month=06/location-{STATION}-20250601.csv.gz"
LISTING = (
    '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
    f"<IsTruncated>false</IsTruncated><Contents><Key>{KEY}</Key></Contents>"
    "</ListBucketResult>"
)
HEADER = '"location_id","sensors_id","location","datetime","lat","lon","parameter","units","value"'
SCOPED = f"""
FROM readings r JOIN station_parameters sp ON sp.id = r.station_parameter_id
WHERE sp.station_id = {STATION}
"""
CLEANUP = (
    f"DELETE FROM readings WHERE station_parameter_id IN "
    f"(SELECT id FROM station_parameters WHERE station_id = {STATION})",
    f"DELETE FROM sensor_aliases WHERE openaq_sensor_id = {SENSOR}",
    f"DELETE FROM station_parameters WHERE station_id = {STATION}",
    f"DELETE FROM stations WHERE id = {STATION}",
)


@pytest.fixture
async def engine() -> AsyncIterator[AsyncEngine]:
    db = make_engine()
    async with db.begin() as conn:
        for sql in CLEANUP:
            await conn.execute(text(sql))
        await conn.execute(text(f"INSERT INTO stations (id, name) VALUES ({STATION}, 'Recon')"))
    yield db
    async with db.begin() as conn:
        for sql in CLEANUP:
            await conn.execute(text(sql))
    await db.dispose()


def archive_client(served: dict[str, str]) -> httpx.AsyncClient:
    def handler(request: httpx.Request) -> httpx.Response:
        if "list-type" in request.url.params:
            return httpx.Response(200, text=LISTING)
        row = f"{STATION},{SENSOR},Recon,2025-06-01T00:15:00+05:30,23.0,72.5,pm10,ug/m3,"
        body = f"{HEADER}\n{row}{served['value']}\n"
        return httpx.Response(200, content=gzip.compress(body.encode()))

    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


async def stored(engine: AsyncEngine) -> list[tuple[Decimal, str]]:
    async with engine.connect() as conn:
        rows = await conn.execute(text(f"SELECT r.value, r.source {SCOPED}"))
        return [(value, source) for value, source in rows]


async def test_patch_replaces_api_value_then_later_patch_replaces_archive(
    engine: AsyncEngine, tmp_path: Path
) -> None:
    api_row = ArchiveRow(
        location_id=STATION,
        sensors_id=SENSOR,
        ts=datetime(2025, 5, 31, 18, 45, tzinfo=UTC),
        parameter="pm10",
        units="ug/m3",
        value=Decimal("1"),
    )
    async with engine.begin() as conn:
        await load_api_rows(conn, STATION, [api_row])
    served = {"value": "50"}
    async with archive_client(served) as client:
        first = await reconcile_days(engine, client, [STATION], DAY, DAY, tmp_path)
        assert (first.files, first.changed, first.failed) == (1, 1, 0)
        assert await stored(engine) == [(Decimal("50"), "archive")]

        again = await reconcile_days(engine, client, [STATION], DAY, DAY, tmp_path)
        assert again.changed == 0

        served["value"] = "55"
        patched = await reconcile_days(engine, client, [STATION], DAY, DAY, tmp_path)
        assert patched.changed == 1
    assert await stored(engine) == [(Decimal("55"), "archive")]
