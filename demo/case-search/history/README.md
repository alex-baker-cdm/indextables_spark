# Measured optimization rounds

Round 1 is preserved as measured. From round 2 onward, raw text stays in the lake: structured full-text results remain a comparator and cannot be kept. See the [IndexTables latency breakdown](indextables-latency-breakdown.md).

| UTC | Candidate | Text p95 before → after | Summary p95 before → after | Est. USD/day before → after | Fastest text route | Decision | PR |
|---|---|---:|---:|---:|---|---|---|
| 2026-12-10T01:13:10.415941+00:00 | optimized.yaml | 612.712 → 48.803 ms | 1.326 → 1.383 ms | 0.365594 → 0.014902 (text) | DuckDB FTS (local Search Optimization analogue; derived index) | Kept: Lower combined p95 without higher estimated query cost; parity passed. | — |
