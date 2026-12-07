"""Count archive files per year for OpenAQ locations inside a bounding box (no data downloaded)."""

import os
import re
import sys
from collections import Counter
from typing import Any

import httpx
from dotenv import load_dotenv

load_dotenv()
KEY = os.environ["OPENAQ_API_KEY"]
BBOX = sys.argv[1] if len(sys.argv) > 1 else "68.1,20.1,74.5,24.7"  # Gujarat, lon/lat
BUCKET = "https://openaq-data-archive.s3.amazonaws.com/"

locations: list[dict[str, Any]] = []
with httpx.Client(timeout=30) as api:
    page = 1
    while True:
        r = api.get(
            "https://api.openaq.org/v3/locations",
            params={"bbox": BBOX, "limit": 1000, "page": page},
            headers={"X-API-Key": KEY},
        )
        r.raise_for_status()
        results = r.json()["results"]
        locations.extend(results)
        if len(results) < 1000:
            break
        page += 1
print(f"locations in bbox: {len(locations)}")

files_by_year: Counter[str] = Counter()
bytes_by_year: Counter[str] = Counter()
with httpx.Client(timeout=60) as s3:
    for i, loc in enumerate(locations, 1):
        token = None
        while True:
            params = {"list-type": "2", "prefix": f"records/csv.gz/locationid={loc['id']}/"}
            if token:
                params["continuation-token"] = token
            body = s3.get(BUCKET, params=params).text
            keys = []
            for block in re.findall(r"<Contents>(.*?)</Contents>", body, flags=re.S):
                k = re.search(r"<Key>([^<]+)</Key>", block)
                sz = re.search(r"<Size>(\d+)</Size>", block)
                if k and sz:
                    keys.append((k.group(1), sz.group(1)))
            for key, size in keys:
                m = re.search(r"year=(\d{4})", key)
                if m:
                    files_by_year[m.group(1)] += 1
                    bytes_by_year[m.group(1)] += int(size)
            nxt = re.search(r"<NextContinuationToken>([^<]+)</NextContinuationToken>", body)
            if not nxt:
                break
            token = nxt.group(1)
        if i % 25 == 0:
            print(f"  listed {i}/{len(locations)} locations", flush=True)

total = sum(files_by_year.values())
print("files by year:", dict(sorted(files_by_year.items())))
print("MB by year:", {y: round(b / 1e6, 1) for y, b in sorted(bytes_by_year.items())})
print(f"total files={total}, total MB={sum(bytes_by_year.values()) / 1e6:.0f}")
print(f"est rows at 700/file={total * 700:,}, at 1000/file={total * 1000:,}")
