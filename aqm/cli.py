"""Command line entry point: python -m aqm.cli <command>."""

import argparse
import asyncio
import os
import socket
import time
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import httpx
from dotenv import load_dotenv
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from aqm.alerts.evaluator import run_cycle
from aqm.analytics.rollups import rebuild_dirty
from aqm.core.budget import CallBudget
from aqm.ingest.api_client import OpenAQClient
from aqm.ingest.downloader import STATIONS, download, list_files
from aqm.ingest.loader import load_archive_day, mark_job_failed
from aqm.ingest.parser import parse_file
from aqm.ingest.poller import poll_handler
from aqm.ingest.reconcile import reconcile_days
from aqm.jobs.claim import enqueue_jobs, enqueue_poll_jobs
from aqm.jobs.worker import archive_handler, by_kind, worker_loop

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


async def enqueue_days(station_ids: list[int], start: date, end: date) -> None:
    engine = make_engine()
    await seed_stations(engine)
    async with httpx.AsyncClient(timeout=60, follow_redirects=True) as client:
        for sid in station_ids:
            found = await list_files(client, sid, start, end)
            created = await enqueue_jobs(engine, "archive", sid, [f.day for f in found])
            print(f"{sid} {STATIONS[sid]}: {len(found)} files, {created} new jobs")
    await engine.dispose()


async def work(name: str, data_dir: Path, lease: float, exit_when_idle: bool) -> None:
    engine = make_engine()
    redis = Redis.from_url(os.environ.get("REDIS_URL", "redis://localhost:6379/0"))
    # A separate client for the API, so the key is never sent to the archive host.
    headers = {"X-API-Key": os.environ.get("OPENAQ_API_KEY", "")}
    async with (
        httpx.AsyncClient(timeout=60, follow_redirects=True) as client,
        httpx.AsyncClient(timeout=60, headers=headers) as api_http,
    ):
        api = OpenAQClient(api_http, CallBudget(redis))
        handler = by_kind(
            {
                "archive": archive_handler(engine, client, data_dir),
                "api": poll_handler(engine, api),
            }
        )
        handled = await worker_loop(
            engine, name, handler, lease_seconds=lease, exit_when_idle=exit_when_idle
        )
    print(f"{name}: handled {handled} jobs")
    await redis.aclose()
    await engine.dispose()


async def poll(station_ids: list[int]) -> None:
    engine = make_engine()
    await seed_stations(engine)
    armed = await enqueue_poll_jobs(engine, station_ids, datetime.now(UTC).date())
    print(f"{armed} poll jobs pending")
    await engine.dispose()


async def reconcile(station_ids: list[int], start: date, end: date, data_dir: Path) -> None:
    engine = make_engine()
    async with httpx.AsyncClient(timeout=60, follow_redirects=True) as client:
        r = await reconcile_days(engine, client, station_ids, start, end, data_dir)
    print(f"reconciled {r.files} files, {r.rows} rows, {r.changed} changed, {r.failed} failed")
    await engine.dispose()


async def rollup() -> None:
    engine = make_engine()
    t0 = time.perf_counter()
    hours = await rebuild_dirty(engine)
    print(f"rebuilt {hours} hours in {time.perf_counter() - t0:.1f}s")
    await engine.dispose()


ADD_RULE = """
INSERT INTO alert_rules (station_id, kind, parameter, threshold, clear_below,
    min_duration_hours, clear_hours, cooldown_hours, max_age_hours)
VALUES (:station, :kind, :parameter, :threshold, :clear_below,
    :min_hours, :clear_hours, :cooldown_hours, :max_age_hours)
RETURNING id
"""


async def add_rule(values: dict[str, object]) -> None:
    engine = make_engine()
    async with engine.begin() as conn:
        rule_id = (await conn.execute(text(ADD_RULE), values)).scalar_one()
    print(f"added rule {rule_id}")
    await engine.dispose()


async def evaluate() -> None:
    engine = make_engine()
    alerts = await run_cycle(engine)
    for a in alerts:
        print(f"{a.event} rule={a.rule_id} station={a.station_id} since={a.since} value={a.value}")
    print(f"{len(alerts)} alerts")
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
    sub.add_parser("rollup", help="rebuild hourly rollups for changed hours")
    sub.add_parser("evaluate", help="rebuild rollups and evaluate alert rules")
    ar = sub.add_parser("add-rule", help="create an alert rule")
    ar.add_argument("--kind", choices=["threshold", "stale"], default="threshold")
    ar.add_argument("--station", type=int, default=None, help="default: all stations")
    ar.add_argument("--parameter", choices=["pm25", "pm10"], default=None)
    ar.add_argument("--threshold", type=Decimal, default=None)
    ar.add_argument("--clear-below", type=Decimal, default=None)
    ar.add_argument("--min-hours", type=int, default=1)
    ar.add_argument("--clear-hours", type=int, default=2)
    ar.add_argument("--cooldown-hours", type=int, default=0)
    ar.add_argument("--max-age-hours", type=int, default=None)
    eq = sub.add_parser("enqueue", help="create archive jobs for days that have files")
    eq.add_argument("--stations", nargs="+", type=int, default=list(STATIONS))
    eq.add_argument("--from", dest="start", type=date.fromisoformat, required=True)
    eq.add_argument("--to", dest="end", type=date.fromisoformat, required=True)
    wk = sub.add_parser("work", help="claim and run jobs until stopped")
    wk.add_argument("--name", default=f"{socket.gethostname()}-{os.getpid()}")
    wk.add_argument("--data-dir", type=Path, default=Path("data"))
    wk.add_argument("--lease", type=float, default=60.0)
    wk.add_argument("--exit-when-idle", action="store_true")
    pl = sub.add_parser("poll", help="create API poll jobs for the latest readings")
    pl.add_argument("--stations", nargs="+", type=int, default=list(STATIONS))
    rc = sub.add_parser("reconcile", help="re-fetch archive files and reload changed values")
    rc.add_argument("--stations", nargs="+", type=int, default=list(STATIONS))
    rc.add_argument("--day", type=date.fromisoformat, required=True)
    rc.add_argument("--to", type=date.fromisoformat, default=None)
    rc.add_argument("--data-dir", type=Path, default=Path("data"))
    args = parser.parse_args()

    if args.command in ("backfill", "enqueue", "poll", "reconcile"):
        unknown = [s for s in args.stations if s not in STATIONS]
        if unknown:
            raise SystemExit(f"unknown station ids: {unknown}")

    if args.command == "backfill":
        asyncio.run(backfill(args.stations, args.start, args.end, args.data_dir))
    elif args.command == "enqueue":
        asyncio.run(enqueue_days(args.stations, args.start, args.end))
    elif args.command == "reconcile":
        asyncio.run(reconcile(args.stations, args.day, args.to or args.day, args.data_dir))
    elif args.command == "poll":
        asyncio.run(poll(args.stations))
    elif args.command == "rollup":
        asyncio.run(rollup())
    elif args.command == "evaluate":
        asyncio.run(evaluate())
    elif args.command == "add-rule":
        fields = (
            "station kind parameter threshold clear_below min_hours clear_hours "
            "cooldown_hours max_age_hours"
        ).split()
        asyncio.run(add_rule({name: getattr(args, name) for name in fields}))
    elif args.command == "work":
        asyncio.run(work(args.name, args.data_dir, args.lease, args.exit_when_idle))
    else:
        asyncio.run(stats())


if __name__ == "__main__":
    main()
