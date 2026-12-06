"""Command line entry point: python -m aqm.cli <command>."""

import argparse
import asyncio
import os
import time
from datetime import date
from pathlib import Path

import httpx
from dotenv import load_dotenv
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from aqm.ingest.downloader import STATIONS, download, list_files
from aqm.ingest.loader import load_archive_day, mark_job_failed
from aqm.ingest.parser import parse_file

SEED_STATION = """
INSERT INTO stations (id, name, provider, licence_note)
VALUES (:id, :name, 'CPCB', 'No licence listed by OpenAQ; personal local use only')
ON CONFLICT (id) DO NOTHING
"""


def make_engine() -> AsyncEngine:
    load_dotenv()
    url = os.environ.get("DATABASE_URL")
    if not url:
        raise SystemExit("DATABASE_URL is not set (check .env)")
    return create_async_engine(url)


async def seed_stations(engine: AsyncEngine) -> None:
    async with engine.begin() as conn:
        for station_id, name in STATIONS.items():
            await conn.execute(text(SEED_STATION), {"id": station_id, "name": name})


async def backfill(station_ids: list[int], start: date, end: date, data_dir: Path) -> None:
    engine = make_engine()
    await seed_stations(engine)
    t0 = time.perf_counter()
    files = rows = failed = 0
    async with httpx.AsyncClient(timeout=60, follow_redirects=True) as client:
        for sid in station_ids:
            found = await list_files(client, sid, start, end)
            print(f"{sid} {STATIONS[sid]}: {len(found)} files in range")
            for f in found:
                try:
                    path = await download(client, f, data_dir)
                    parsed = list(parse_file(path))
                    async with engine.begin() as conn:
                        result = await load_archive_day(conn, sid, f.day, parsed)
                except Exception as exc:
                    failed += 1
                    print(f"  FAILED {sid} {f.day}: {exc}")
                    async with engine.begin() as conn:
                        await mark_job_failed(conn, sid, f.day, str(exc)[:500])
                    continue
                files += 1
                rows += result.rows_in_file
    secs = time.perf_counter() - t0
    print(
        f"done: {files} files, {rows} rows, {failed} failed, {secs:.1f}s, {rows / secs:.0f} rows/s"
    )
    await engine.dispose()


async def stats() -> None:
    engine = make_engine()
    async with engine.connect() as conn:
        queries = {
            "stations": "SELECT count(*) FROM stations",
            "series (station_parameters)": "SELECT count(*) FROM station_parameters",
            "sensor_aliases": "SELECT count(*) FROM sensor_aliases",
            "readings": "SELECT count(*) FROM readings",
        }
        for label, sql in queries.items():
            print(f"{label}: {(await conn.execute(text(sql))).scalar_one()}")
        jobs = await conn.execute(
            text("SELECT status, count(*) FROM ingestion_jobs GROUP BY status ORDER BY status")
        )
        print("jobs:", {status: n for status, n in jobs})
    await engine.dispose()


def main() -> None:
    parser = argparse.ArgumentParser(prog="aqm")
    sub = parser.add_subparsers(dest="command", required=True)
    bf = sub.add_parser("backfill", help="download and load archive files")
    bf.add_argument("--stations", nargs="+", type=int, default=list(STATIONS))
    bf.add_argument("--from", dest="start", type=date.fromisoformat, required=True)
    bf.add_argument("--to", dest="end", type=date.fromisoformat, required=True)
    bf.add_argument("--data-dir", type=Path, default=Path("data"))
    sub.add_parser("stats", help="row counts and job status")
    args = parser.parse_args()

    if args.command == "backfill":
        unknown = [s for s in args.stations if s not in STATIONS]
        if unknown:
            raise SystemExit(f"unknown station ids: {unknown}")
        asyncio.run(backfill(args.stations, args.start, args.end, args.data_dir))
    else:
        asyncio.run(stats())


if __name__ == "__main__":
    main()
