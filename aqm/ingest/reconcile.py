"""Reconcile: re-fetch archive files so late patches replace older API and archive values."""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import httpx
from sqlalchemy.ext.asyncio import AsyncEngine

from aqm.ingest.downloader import download, list_files
from aqm.ingest.loader import load_archive_day
from aqm.ingest.parser import parse_file


@dataclass(frozen=True, slots=True)
class ReconcileResult:
    files: int
    rows: int
    changed: int
    failed: int


async def reconcile_days(
    engine: AsyncEngine,
    client: httpx.AsyncClient,
    station_ids: Sequence[int],
    start: date,
    end: date,
    data_dir: Path,
) -> ReconcileResult:
    """Download every file in range again and reload it. Unchanged rows are not rewritten."""
    files = rows = changed = failed = 0
    for sid in station_ids:
        for f in await list_files(client, sid, start, end):
            try:
                path = await download(client, f, data_dir, force=True)
                parsed = list(parse_file(path))
                async with engine.begin() as conn:
                    result = await load_archive_day(conn, sid, f.day, parsed, track_job=False)
            except Exception as exc:
                failed += 1
                print(f"  FAILED {sid} {f.day}: {exc}")
                continue
            files += 1
            rows += result.rows_in_file
            changed += result.rows_written
    return ReconcileResult(files=files, rows=rows, changed=changed, failed=failed)
