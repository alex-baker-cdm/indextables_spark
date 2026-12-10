# IndexTables latency breakdown before round 2

2,000,000 raw events in S3, one companion split, IndexTables 0.5.5 and local Spark 3.5.3. One session, three untimed warm-ups, then nine timed searches interleaved with `SELECT id FROM range(1)`. Session startup was **3,771.620 ms**, not included in per-query measurements. All times below are ms.

| Sample | Phrase | IDs | Spark floor | View / DataFrame | Explicit planning | Collect to Python | End to end | Reader pipeline, each scan |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 0 | processor timeout | 480 | 92.570 | 99.834 | 301.334 | 155.734 | 556.917 | 21.3 + 22.8 |
| 1 | retry queue | 101 | 35.807 | 81.173 | 301.907 | 131.307 | 514.399 | 16.0 + 15.7 |
| 2 | gateway upgrade | 100 | 43.764 | 77.365 | 294.902 | 116.703 | 488.981 | 19.6 + 21.1 |
| 3 | processor timeout | 480 | 27.602 | 80.280 | 291.387 | 139.818 | 511.498 | 30.5 + 30.2 |
| 4 | retry queue | 101 | 28.278 | 75.304 | 378.324 | 120.121 | 573.760 | 15.7 + 16.1 |
| 5 | gateway upgrade | 100 | 43.684 | 87.238 | 293.722 | 114.480 | 495.451 | 17.8 + 17.4 |
| 6 | processor timeout | 480 | 32.785 | 77.268 | 305.258 | 108.703 | 491.245 | 22.2 + 21.7 |
| 7 | retry queue | 101 | 33.203 | 76.267 | 292.910 | 123.043 | 492.233 | 15.8 + 15.9 |
| 8 | gateway upgrade | 100 | 31.650 | 79.857 | 292.654 | 148.533 | 521.055 | 15.4 + 15.3 |

At the observed p95 sample (#4), **453.628 ms** was spent before collection and **120.121 ms** in collection. The two reader pipeline timings total **31.8 ms**, nested inside Spark stages, not additional time. The reader logs cover split-engine setup, query build, native streaming start and next batch, and Arrow assembly; the native timers include retrieval and are not a search-only CPU counter. The sorted SQL plan ran two scans, so the explicit planning interval is not all planner CPU either. Spark scheduling, result serialization and Python transfer are included in the outer measurements, not claimed as individually isolated. The no-op floor was 33.203 ms median and 92.570 ms p95; it is not a subtraction baseline for the full query.

One representative warm scan took **15.3 ms**: engine creation **0.5 ms**, query build **0.2 ms**, streaming start **1.1 ms**, next batch **13.3 ms** across two batches, and assembly **0.1 ms**. The first cold scan took **2,445.5 ms**, including **808.9 ms** for streaming start and **1,585.2 ms** for next batch. It is excluded from the warm table.

The measured 573.760 ms p95 is primarily outside the reader pipeline, consistent with the earlier roughly 600 ms end-to-end result; it does not establish a pure Tantivy latency or production crossover. Reproduce with `python profile_index.py --jar indextables.jar --work .local/profile-index` and inspect the INFO `ReadPipelineMetrics` alongside the JSON samples.
