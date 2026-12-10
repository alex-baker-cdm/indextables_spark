# Capital One demo — five-minute walkthrough

Run commands from `demo/case-search` in the [configured demo shell](https://github.com/alex-baker-cdm/indextables_spark/blob/devin/task-2-capone-support-search-demo/demo/case-search/README.md#set-up-and-run).

1. **Start live** — [TBD: live kickoff, not yet run end to end]. Tentative: `python case_search.py --jar indextables.jar live --day 2026-01-15`.\
   “I’ll land a new day of synthetic payments so the Bot ‘C1 demo prep’ has fresh data to watch while we talk.”
2. **Explain the setup** — [Open the diagram](https://github.com/alex-baker-cdm/indextables_spark/blob/devin/task-7-c1-demo-walkthrough/docs/capital-one-demo/architecture.png).\
   “Raw events stay in S3; Spark builds the search index and sends only daily summaries to Snowflake.”\
   [Local Spark, 20M events](https://github.com/alex-baker-cdm/indextables_spark/blob/devin/task-2-capone-support-search-demo/demo/case-search/history/scale-benchmark.md): rare-error median **468 ms** with IndexTables vs **7,418 ms** scanning the same Parquet. [TBD: 200M EMR.]
3. **Show a completed investigation** — [Open the Jan 14 evidence](https://github.com/alex-baker-cdm/indextables_spark/blob/devin/task-2-fix-gateway-timeout/demo/case-search/history/incidents/2026-01-14-card-payments.md).\
   “Snowflake flagged the spike, IndexTables found responses that exceeded the gateway timeout, and a replay verified the fix.”
4. **Catch the bug** — [TBD: Devin App URL and parity-probe clicks; Devin sign-in required]. Fallback: [open the IndexTables fix](https://github.com/alex-baker-cdm/indextables_spark/pull/3).\
   “The payment incident is planted; the IndexTables bug is real: the same date-filtered search returned **0 rows vs 12** from raw Parquet.”
5. **Catch the optimization** — [TBD: optimization PR and measured rerun].\
   “The Bot ‘C1 demo prep’ saw time spent outside the index reader and tested reusing Spark query plans: [TBD: before → after p95].”

“Now let’s turn from payment investigations to red teaming and Devin Security.”

### Backup

- **Snowflake:** `python case_search.py query summary`. The live Snowflake run returned 84 daily rows, 84/84 parity and 542 ms summary p95. The Jan 14 alert found 503 failures in 23,810 payments.
- **Watch loop:** Measures and posts events by webhook. C1 demo prep decides, records why, and starts the investigation or tuning agents that open PRs.
- **Optimization candidate:** `python case_search.py round candidates/reuse-index-plan.yaml --history .local/history --output .local/round.json`. Reuses [Spark DataFrames, not output rows](https://github.com/alex-baker-cdm/indextables_spark/blob/devin/task-2-capone-support-search-demo/demo/case-search/README.md#benchmark-and-rounds). [TBD: parity and keep/reject decision.]
- **If Scott asks:** PARQUET_ONLY has no native timestamp fast field, so Spark applies the date filter instead. [`IndexTables4SparkScanBuilder.scala`](https://github.com/alex-baker-cdm/indextables_spark/blob/13055d1bffe7e10160554748f5efd3a2248a0a3e/src/main/scala/io/indextables/spark/core/IndexTables4SparkScanBuilder.scala) also removes duplicate top-level INDEXQUERY conjuncts for non-partition timestamp ranges. 112 tests passed; the full suite and live S3 were not run. [TBD: does leaving timestamp ranges to Spark cost filtering speed?]
