"""Profile duplicate (station, parameter, units, ts) rows across archive files on disk."""

import sys
from collections import Counter, defaultdict
from datetime import datetime
from decimal import Decimal
from pathlib import Path

from aqm.ingest.parser import parse_file

root = Path(sys.argv[1] if len(sys.argv) > 1 else "data/archive")
files = sorted(p for p in root.rglob("*") if p.name.endswith((".csv", ".csv.gz")))

Item = tuple[int, Decimal, str]
groups: dict[tuple[int, str, str, datetime], list[Item]] = defaultdict(list)
rows_by_year: Counter[int] = Counter()
sensors_by_series: dict[tuple[int, str, str, int], set[int]] = defaultdict(set)

for f in files:
    for r in parse_file(f):
        key = (r.location_id, r.parameter, r.units, r.ts)
        groups[key].append((r.sensors_id, r.value, f.name))
        rows_by_year[r.ts.year] += 1
        sensors_by_series[(r.location_id, r.parameter, r.units, r.ts.year)].add(r.sensors_id)

print(f"files={len(files)} keys={len(groups)} rows_by_year={dict(sorted(rows_by_year.items()))}")

cases: Counter[str] = Counter()
by_param: Counter[tuple[str, str]] = Counter()
by_year: Counter[int] = Counter()
cross_file = 0
examples: dict[str, list[tuple[int, str, str, str, list[Item]]]] = defaultdict(list)

for key, items in groups.items():
    if len(items) < 2:
        continue
    sensors = {i[0] for i in items}
    values = {i[1] for i in items}
    case = (
        ("same_sensor" if len(sensors) == 1 else "diff_sensors")
        + "/"
        + ("same_value" if len(values) == 1 else "diff_value")
    )
    cases[case] += 1
    by_param[(key[1], key[2])] += 1
    by_year[key[3].year] += 1
    if len({i[2] for i in items}) > 1:
        cross_file += 1
    if len(examples[case]) < 3:
        examples[case].append((key[0], key[1], key[2], key[3].isoformat(), items))

print(f"duplicate groups={sum(cases.values())} cross_file={cross_file}")
print("cases:", dict(cases))
print("by year:", dict(sorted(by_year.items())))
print("top (param, units):", by_param.most_common(10))
multi = Counter(len(s) for s in sensors_by_series.values())
print("sensors per (station,param,units,year):", dict(sorted(multi.items())))
for case, ex in examples.items():
    print(f"--- {case}")
    for e in ex:
        print(e)
