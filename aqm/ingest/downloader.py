"""Anonymous HTTPS access to the OpenAQ archive bucket."""

import re
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import httpx

BASE_URL = "https://openaq-data-archive.s3.amazonaws.com"
NS = {"s3": "http://s3.amazonaws.com/doc/2006-03-01/"}
KEY_RE = re.compile(r"location-(\d+)-(\d{8})\.csv\.gz$")

STATIONS: dict[int, str] = {
    5631: "Maninagar",
    227533: "Rakhial",
    227534: "Gyaspur",
    227536: "Chandkheda",
    228297: "SVPI Airport Hansol",
    228298: "Sardar Patel Stadium",
    228300: "SAC ISRO Satellite",
    228303: "SAC ISRO Bopal",
    301387: "Raikhad",
}


@dataclass(frozen=True, slots=True)
class ArchiveFile:
    station_id: int
    day: date
    key: str


def parse_listing(xml_text: str) -> tuple[list[str], str | None]:
    """Return (keys, next continuation token) from one S3 ListObjectsV2 page."""
    root = ET.fromstring(xml_text)
    keys = [el.text or "" for el in root.findall("s3:Contents/s3:Key", NS)]
    truncated = root.findtext("s3:IsTruncated", default="false", namespaces=NS) == "true"
    token = root.findtext("s3:NextContinuationToken", namespaces=NS) if truncated else None
    return keys, token


def file_from_key(key: str) -> ArchiveFile | None:
    match = KEY_RE.search(key)
    if match is None:
        return None
    d = match.group(2)
    return ArchiveFile(int(match.group(1)), date(int(d[:4]), int(d[4:6]), int(d[6:])), key)


async def list_files(
    client: httpx.AsyncClient, station_id: int, start: date, end: date
) -> list[ArchiveFile]:
    found: list[ArchiveFile] = []
    for year in range(start.year, end.year + 1):
        prefix = f"records/csv.gz/locationid={station_id}/year={year}/"
        token: str | None = None
        while True:
            params = {"list-type": "2", "prefix": prefix}
            if token:
                params["continuation-token"] = token
            resp = await client.get(BASE_URL + "/", params=params)
            resp.raise_for_status()
            keys, token = parse_listing(resp.text)
            for key in keys:
                f = file_from_key(key)
                if f is not None and start <= f.day <= end:
                    found.append(f)
            if token is None:
                break
    return sorted(found, key=lambda f: f.day)


async def download(
    client: httpx.AsyncClient,
    f: ArchiveFile,
    data_dir: Path,
    attempts: int = 3,
    force: bool = False,
) -> Path:
    """Download to data_dir/archive/<station>/; skip files already on disk."""
    dest = data_dir / "archive" / str(f.station_id) / f.key.rsplit("/", 1)[-1]
    if dest.exists() and not force:
        return dest
    dest.parent.mkdir(parents=True, exist_ok=True)
    part = dest.with_suffix(dest.suffix + ".part")
    for attempt in range(1, attempts + 1):
        try:
            async with client.stream("GET", f"{BASE_URL}/{f.key}") as resp:
                resp.raise_for_status()
                with part.open("wb") as fh:
                    async for chunk in resp.aiter_bytes():
                        fh.write(chunk)
            part.replace(dest)
            return dest
        except httpx.TransportError:
            if attempt == attempts:
                raise
    raise RuntimeError("unreachable")
