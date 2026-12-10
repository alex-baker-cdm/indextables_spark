# Capital One demo — five-minute walkthrough

Run commands from `demo/case-search` in the [configured demo shell](https://github.com/alex-baker-cdm/indextables_spark/blob/devin/task-2-capone-support-search-demo/demo/case-search/README.md#set-up-and-run).

1. **Start live** — [TBD: verified live kickoff command and dashboard URL].\
   “The payment incident is planted; the IndexTables bug is real, and the Bot ‘C1 demo prep’ follows the evidence for both.”
2. **Explain the setup** — [Open the diagram](https://github.com/alex-baker-cdm/indextables_spark/blob/devin/task-7-c1-demo-walkthrough/docs/capital-one-demo/architecture.png).\
   “Raw events stay in S3; Spark builds the IndexTables companion for event search and sends only daily summaries to Snowflake for alerts.”
3. **Show a completed investigation** — [Open the Jan 14 evidence](https://github.com/alex-baker-cdm/indextables_spark/blob/devin/task-2-fix-gateway-timeout/demo/case-search/history/incidents/2026-01-14-card-payments.md).\
   “Snowflake flagged the spike, IndexTables found responses that exceeded the gateway timeout, and a replay verified the fix.”
4. **Return to the Bot** — [TBD: live dashboard showing alert, parity probe and measured optimization].\
   “The Bot ‘C1 demo prep’ uses slow queries to decide what to tune and mismatched results to decide what to investigate, then verifies changes with a rerun.”
5. **Hand off** — [Open the IndexTables fix](https://github.com/alex-baker-cdm/indextables_spark/pull/3).\
   “The timestamp fix took the local search from zero results to all twelve; next, we’ll turn from this non-security example to red teaming and Devin Security.”

### Backup

- **Snowflake:** `python case_search.py query summary`. The demo team reported 84 summary rows and 84/84 parity on real Snowflake; the Jan 14 alert found 503 failures in 23,810 payments.
- **Optimization candidate:** `python case_search.py round candidates/reuse-index-plan.yaml --history .local/history --output .local/round.json`. The [profile](https://github.com/alex-baker-cdm/indextables_spark/blob/devin/task-2-capone-support-search-demo/demo/case-search/history/indextables-latency-breakdown.md) points outside the index reader; the candidate reuses Spark DataFrames for repeated queries, not output rows. No plan-reuse measurement is in committed history. [TBD: optimization PR, measured p95, parity and decision.]
- **If Scott asks:** `python case_search.py search-events 'processor timeout' --day 2026-01-14 --product card` uses HYBRID by default; [PR #3](https://github.com/alex-baker-cdm/indextables_spark/pull/3) shows the PARQUET_ONLY regression. [`IndexTables4SparkScanBuilder.scala`](https://github.com/alex-baker-cdm/indextables_spark/blob/13055d1bffe7e10160554748f5efd3a2248a0a3e/src/main/scala/io/indextables/spark/core/IndexTables4SparkScanBuilder.scala) leaves non-partition timestamp ranges to Spark and removes duplicate top-level INDEXQUERY conjuncts. 112 tests passed; the full suite and live S3 were not run.
- **Scale:** [Local Spark results](https://github.com/alex-baker-cdm/indextables_spark/blob/devin/task-2-capone-support-search-demo/demo/case-search/history/scale-benchmark.md). [TBD: 200M EMR results and named query's warm p95 for Spark Parquet scan vs IndexTables; not a Snowflake comparison.]
