# IndexTables latency breakdown

## Plan reuse with transaction-version checking (PR #5)

On the same 2M fixture, Spark 3.5.3 and released IndexTables 0.5.5, 30 interleaved samples per route across three phrases measured **581.180 → 115.038 ms p50** and **796.612 → 141.504 ms p95**. All timed results matched the exact sorted ID lists of the uncached route (480, 101 and 100 IDs). The before route uses the original load/view/SQL/collect path. The after route reuses the DataFrame plan, not its results, and includes an S3 check for new transaction-log versions on every call. These numbers supersede the nine-sample optimization comparison as the headline for PR #5; the historical round remains as recorded.

| Measurement | p50 (ms) | p95 (ms) |
| --- | ---: | ---: |
| S3 transaction-version listing (separate probe of the after-path check) | 81.394 | 89.341 |
| Transaction-log factory and metadata lookup (separate warm probe) | 36.839 | 47.908 |
| Parse schema from metadata JSON (separate probe) | 2.016 | 5.010 |
| Provider load and register view (includes metadata/schema resolution) | 79.245 | 144.970 |
| SQL construction and Catalyst analysis | 5.384 | 7.775 |
| Catalyst optimization call | 238.744 | 351.559 |
| Physical planning call | 103.111 | 149.150 |
| IndexTables split planning (nested; includes metadata filtering and locality) | 101.450 | 147.300 |
| IndexTables native split filtering (nested inside split planning) | 99.900 | 144.800 |
| Spark stage submission to first task launch (sum across stages) | 8.500 | 24.000 |
| Reader pipeline (sum across scans, includes Arrow assembly) | 40.200 | 70.100 |
| Collect to Python (includes remaining scheduling, scan, serialization and transfer) | 113.346 | 157.901 |
| One-row Spark query floor | 27.512 | 49.337 |

[Raw samples](indextables-plan-reuse.json) include 30 separate phase profiles and Spark event-log scheduling measurements. The sorted query can trigger work during planning; these are timed API calls, not isolated Catalyst CPU times. Nested measurements and separate probes cannot be added to the outer timings. The metrics do not independently isolate S3 transaction I/O from warm snapshot lookup, split listing from other metadata work, or Python serialization from collect. The measured win is an application plan-reuse optimization; the split planning measurements also point to a candidate for profiling inside IndexTables, not an upstream fix measured here.

In the separate [PR #6](https://github.com/alex-baker-cdm/indextables_spark/pull/6) test (20M rows, 14 daily splits, 40 runs per configuration), four native transaction-log calls took about 230 ms per query. That measures broader transaction-log work on a different workload than our 36.839 ms median factory-and-metadata probe; our result neither reproduces nor contradicts the 230 ms figure. PR #6 planned 1 split instead of 14 in PARQUET_ONLY and returned the same 12 displayed records. Split open took under 1 ms and execution saved about 7.5 ms, but end-to-end p50 rose from 611 to 662 ms and p95 fell from 731 to 706 ms. This shows pruning, not a demonstrated latency win. The demo remains pinned to PR #3 for the fix comparison.

## Where split planning runs (30 instrumented 2M queries)

Phase markers put split planning at **88.4 ms p50 inside physical planning** and **0.5 ms p50 inside collect** in the follow-up run. The scan's timer covers native filtering (`getPartitionColumns` and `listFilesWithMetadata` when the lazy result isn't already available) plus other split-planning work. It does not time all four native calls independently. Optimization is not a measurement of Catalyst CPU: the rest of the call, including any metadata/statistics work, remains unseparated.

This table uses the actual lower-median and p95 **total-time samples** from the separate instrumented phase run, not a sum of independent percentiles. Every timed millisecond belongs to one row.

| Exclusive wall-time component | Sample 20 (ms) | Sample 15 (ms) | PR #5 cache hit | PR #7 fresh plan |
| --- | ---: | ---: | --- | --- |
| Provider load and view registration, including metadata/schema | 72.848 | 84.381 | Skipped | Not where the three scan-builder listings originate |
| SQL construction and analysis | 5.212 | 7.741 | Skipped | Not where the three scan-builder listings originate |
| Optimization call, metadata/statistics not broken out | 221.964 | 215.930 | Skipped | Reuses two redundant unfiltered listings in scan-builder work; not independently timed here |
| Split planning inside physical planning | 88.700 | 91.000 | Cached plan avoids the first filtered listing | Keeps filtered listing |
| Rest of physical planning | 1.723 | 2.002 | Skipped | No exclusive saving isolated here |
| Split planning inside collect | 0.400 | 0.400 | Execution still runs | Keeps filtered listing when needed |
| Rest of collect, including execution, scheduling and Python transfer | 89.456 | 109.294 | Execution still runs | No exclusive saving isolated here |
| **Total** | **480.303** | **510.748** | Adds a separate per-query S3 version lookup | No version-checking change |

The [PR #7](https://github.com/alex-baker-cdm/indextables_spark/pull/7) follow-up identifies the **~230 ms** in PR #6 as four warm `listFilesArrow` calls (~57 ms each), excluding `nativeGetSnapshotInfo` (~29 ms per call). Three unfiltered listings come from scan-builder work: detecting PARQUET_ONLY, getting doc-mapping metadata and validating the INDEXQUERY schema. Those are filter pushdown/build operations during V2 optimization, not provider view registration. The fourth is the filtered scan listing; `getFilteredActions` is lazy and may first execute in `estimateStatistics` or in `planInputPartitions`. Our phase markers captured it predominantly in physical planning on the 2M **HYBRID** fixture. We did not measure the exact locations or costs of all four calls in the same run, so do not subtract 230 ms from these numbers. PR #7 reduces four listings to two and measured 664 → 400 ms p50 on 20M PARQUET_ONLY with identical 4,780 uncapped IDs. PR #5 avoids fresh planning entirely on a version-checked cache hit; PR #7 makes a fresh plan cheaper. The 81 ms S3 filename version lookup and the 37 ms metadata probe are narrower, separately timed operations, not additional rows in the before-path table.

## Historical nine-sample profile before round 2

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

The historical round's **511.478 ms** p95 improvement (576.653 − 65.175 ms) is the difference between two end-to-end percentiles, not a direct measurement of plan rebuild time. Separately, sample 3 above took **511.498 ms** end to end: 80.280 ms on view/DataFrame creation, 291.387 ms in the explicit planning call and 139.818 ms collecting to Python, with two nested reader pipeline measurements of 30.5 and 30.2 ms. The nine-sample p95 of 573.760 ms was primarily outside the reader pipeline; neither result establishes pure Tantivy latency or a production crossover. Reproduce with `python profile_index.py --jar indextables.jar --work .local/profile-index` and inspect the INFO `ReadPipelineMetrics` alongside the JSON samples.
