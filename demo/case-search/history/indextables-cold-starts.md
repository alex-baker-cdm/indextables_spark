# IndexTables cold starts: batch event search

## Production observation (read-only)

On 10 December 2026, 02:29–10:25 UTC, the EC2 `capone-demo-watch` journal recorded 12 Spark starts across 418 watch cycles (2.9%): one initial start and 11 stop/start sequences, with no automatic restarts or failed exits. No further starts were recorded after 06:09 UTC. This is one deployment-heavy window, not a daily baseline.

Matching the journal starts to `CAPONE_DEMO.PAYMENT_EVENTS_DEMO.QUERY_TELEMETRY`, the latest config's first HYBRID IndexTables parity query after startup took 2.333 s p50 and 3.580 s p95 (9 samples); later ticks took 0.544 s p50 and 0.707 s p95 (390 samples). The preceding raw Parquet probe initializes Spark: it took 15.581 s p50 at startup versus 1.932 s on later ticks. Those are watcher measurements, not CLI timings or evidence that the index cache was empty.

## Staging before/after

Ran three separate `search-events` invocations on baseline `d794375f6a6c`, then one `search-events --batch requests.json` invocation on the same host. Both used `CASE_SEARCH_ENV=staging`, the same 2M-event S3 fixture (`staging/payment-events/v1`), the same `text/hybrid` companion and default router (prewarm off), Spark 3.5.3 / Java 17 / IndexTables 0.5.5, and Snowflake staging telemetry (`CAPONE_DEMO.PAYMENT_EVENTS_STAGING`). Each arm started with an empty, separate workspace and disk cache; the three baseline processes shared their workspace with each other.

All three searches targeted `2026-01-14`, product `card`, in the order below. Request time runs from the start of the uncapped count to the end of detail retrieval, including any Spark startup in that interval. JVM starts are based on distinct PySpark gateway process IDs. Total wall time includes CLI startup, result output, telemetry flush and process shutdown. The batch prints the array after all requests complete; the per-request timings are internal, not time to visible output.

| Search | Separate invocations | One batch | Uncapped total (both) | Displayed IDs (both) |
| --- | ---: | ---: | ---: | ---: |
| processor timeout | 15.563 s | 16.235 s | 480 | 12 |
| retry queue | 11.296 s | 1.393 s | 3 | 3 |
| gateway upgrade | 11.320 s | 1.130 s | 2 | 2 |

| | Separate invocations | One batch |
| --- | ---: | ---: |
| Spark JVMs | 3 (28821, 29257, 29573) | 1 (29979) |
| Total wall time | 45.390 s | 20.607 s |

The batch avoided two JVM starts and reduced elapsed time by **54.6%** in this run. It did not make the first request faster. All three uncapped totals and **all 17 displayed event IDs in order** matched exactly. This was one run per arm, not a latency distribution; independent CLI invocations or workers on separate hosts do not share a JVM.

## Regression test

Before adding the flag, `python -m unittest test_case_search.CaseSearchTest.test_search_batch_reuses_one_spark_engine_and_preserves_each_result` from `demo/case-search` failed:

```text
case_search.py search-events: error: argument phrase: invalid choice: '/tmp/tmpeits662j/requests.json' (choose from 'processor timeout', 'retry queue', 'gateway upgrade', 'bank route rejected')
SystemExit: 2
Ran 1 test in 0.007s
FAILED (errors=1)
```

After the change, `python -m unittest discover -s demo/case-search -p 'test_*.py'` from the repo root reported:

```text
Ran 25 tests in 0.744s

OK
```
