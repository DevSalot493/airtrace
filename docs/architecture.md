
# Architecture notes

## Series key and duplicate rule

The series key is `(station, parameter, units)`. OpenAQ sensor ids change between years for the same
station and parameter, so `sensor_aliases` maps every sensor id onto its series.

Duplicate profiling covered 684 archive files and 454,284 keys: Nov 2021 to Mar 2022 for two stations,
and Jun and Dec 2025 for all nine stations. There were no repeated (station, parameter, units, timestamp)
rows within or across files, and each series had exactly one reporting sensor per year.

Safety net: if a file ever contains two rows for one key, the row from the highest sensor id is kept, and
the loader reports the count as `duplicates_in_file`. Units differ between years (for example 2021 gases
in ug/m3, 2025 gases in ppb), so old and new data form separate series. Conversion happens in the AQI step.

## Readings from two sources

- An API reading is stamped with `period.datetimeTo` (UTC), which matches the archive timestamp.
- The archive is authoritative. API values only change rows that came from the API.
- A nightly reconcile downloads the last 5 days of archive files again and applies patches.

## Hourly rollups

- An hour is an IST clock hour labelled by its start. It covers readings with H < ts <= H + 1h.
- Each load queues the hours it changed in `dirty_hours`, in the same transaction.
- The rebuild takes queued hours with `FOR UPDATE SKIP LOCKED` and recomputes only those.

## Alerts

- Threshold rules use hourly averages of PM2.5 or PM10. They fire after a minimum number of
  consecutive hours above the threshold and resolve after consecutive hours below a lower bound.
- A missing hour breaks a streak. An hour is never evaluated twice.
- An hour is evaluated once it has 4 samples or a newer hour exists.
- Stale rules fire when a station has sent nothing for longer than the rule allows.
- State is kept per rule and station, and the row is locked while it is evaluated.

### Limits

- Only the last 24 hours are evaluated, so data arriving later than that raises no alert.
- A late change to an hour already evaluated does not change the alert state.
- Alerts are printed, not yet stored or delivered.
