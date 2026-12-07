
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
