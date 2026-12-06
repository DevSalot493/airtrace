import gzip
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest

from aqm.ingest.parser import ArchiveParseError, parse_file, parse_lines

UNQUOTED = "location_id,sensors_id,location,datetime,lat,lon,parameter,units,value"
QUOTED = '"location_id","sensors_id","location","datetime","lat","lon","parameter","units","value"'


def test_unquoted_header_converts_offset_to_utc() -> None:
    lines = [UNQUOTED, "1,10,Test Station,2021-01-01T00:45:00+05:30,23.0,72.5,pm10,ug/m3,12.5"]
    (row,) = parse_lines(lines)
    assert row.ts == datetime(2020, 12, 31, 19, 15, tzinfo=UTC)
    assert row.ts.utcoffset().total_seconds() == 0  # type: ignore[union-attr]
    assert row.value == Decimal("12.5")
    assert (row.location_id, row.sensors_id, row.parameter, row.units) == (
        1,
        10,
        "pm10",
        "ug/m3",
    )


def test_quoted_header_and_comma_in_name() -> None:
    lines = [
        QUOTED,
        '1,10,"Test, Station",2025-06-01T10:00:00+05:30,23.0,72.5,pm25,ug/m3,40',
    ]
    (row,) = parse_lines(lines)
    assert row.parameter == "pm25"
    assert row.value == Decimal("40")


def test_blank_value_is_skipped() -> None:
    lines = [
        UNQUOTED,
        "1,10,S,2025-06-01T10:00:00+05:30,23.0,72.5,no2,ug/m3,",
        "1,10,S,2025-06-01T11:00:00+05:30,23.0,72.5,no2,ug/m3,7",
    ]
    assert len(list(parse_lines(lines))) == 1


def test_naive_datetime_is_rejected() -> None:
    lines = [UNQUOTED, "1,10,S,2025-06-01T10:00:00,23.0,72.5,no2,ug/m3,7"]
    with pytest.raises(ArchiveParseError, match="line 2"):
        list(parse_lines(lines))


def test_missing_column_is_rejected() -> None:
    with pytest.raises(ArchiveParseError, match="missing columns"):
        list(parse_lines(["location_id,value", "1,2"]))


def test_gzip_file_roundtrip(tmp_path: Path) -> None:
    path = tmp_path / "location-1-20250601.csv.gz"
    text = "\n".join([QUOTED, "1,10,S,2025-06-01T10:00:00+05:30,23.0,72.5,co,ppm,0.4"]) + "\n"
    with gzip.open(path, "wt", encoding="utf-8") as fh:
        fh.write(text)
    rows = list(parse_file(path))
    assert len(rows) == 1
    assert rows[0].ts == datetime(2025, 6, 1, 4, 30, tzinfo=UTC)
