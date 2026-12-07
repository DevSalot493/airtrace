
# Baseline archive load (sequential loader, one file per transaction)

Clean load into an empty database, files already on disk, nine Ahmedabad stations.

| Slice    | Files | Rows    | Seconds | Rows/s |
| -------- | ----- | ------- | ------- | ------ |
| Dec 2025 | 248   | 244,079 | 34.2    | 7,143  |
| Jun 2025 | 270   | 184,284 | 37.1    | 4,972  |

About 137 ms per file in both runs, so time is dominated by per-file overhead rather than row count.

Wider slice (Gujarat, 28 locations): 21,529 archive files, about 82 MB compressed, estimated 11-17M rows.
