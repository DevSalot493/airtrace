"""Parse OpenAQ archive CSV files (plain or gzip)."""

import csv
import gzip
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path

REQUIRED_COLUMNS = ("location_id", "sensors_id", "datetime", "parameter", "units", "value")


class ArchiveParseError(ValueError):
    """Raised when a file is malformed. Parsing fails loudly, never skips silently."""


@dataclass(frozen=True, slots=True)
class ArchiveRow:
    location_id: int
    sensors_id: int
    ts: datetime  # timezone-aware, UTC
    parameter: str
    units: str
    value: Decimal


def parse_lines(lines: Iterable[str]) -> Iterator[ArchiveRow]:
    reader = csv.reader(lines)
    header = next(reader, None)
    if header is None:
        return
    names = [h.strip().strip('"').lower() for h in header]
    missing = [c for c in REQUIRED_COLUMNS if c not in names]
    if missing:
        raise ArchiveParseError(f"missing columns: {missing}")
    idx = {name: i for i, name in enumerate(names)}

    for lineno, rec in enumerate(reader, start=2):
        if not rec:
            continue
        raw_value = rec[idx["value"]].strip()
        if raw_value == "":
            continue  # blank measurement: nothing to store
        try:
            ts = datetime.fromisoformat(rec[idx["datetime"]].strip())
            if ts.tzinfo is None:
                raise ArchiveParseError(f"line {lineno}: datetime has no UTC offset")
            value = Decimal(raw_value)
            if not value.is_finite():
                raise ArchiveParseError(f"line {lineno}: non-finite value {raw_value!r}")
            yield ArchiveRow(
                location_id=int(rec[idx["location_id"]]),
                sensors_id=int(rec[idx["sensors_id"]]),
                ts=ts.astimezone(UTC),
                parameter=rec[idx["parameter"]].strip().lower(),
                units=rec[idx["units"]].strip(),
                value=value,
            )
        except (ValueError, InvalidOperation, IndexError) as exc:
            if isinstance(exc, ArchiveParseError):
                raise
            raise ArchiveParseError(f"line {lineno}: {exc}") from exc


def parse_file(path: Path) -> Iterator[ArchiveRow]:
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", encoding="utf-8-sig", newline="") as fh:
        yield from parse_lines(fh)
