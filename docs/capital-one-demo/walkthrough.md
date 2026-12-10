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
- **If Scott asks:** [PR #3](https://github.com/alex-baker-cdm/indextables_spark/pull/3) leaves date filtering to Spark because PARQUET_ONLY has no native timestamp fast field. On the read-only 2M-event S3 fixture, raw Parquet and HYBRID each returned 12; PARQUET_ONLY went from 0 on 0.5.5 to the same 12 records. No skipping was lost: both versions planned one split and skipped none, since the PARQUET_ONLY manifest has no timestamp bounds.
  - **Cost (fixed jar, live S3; 3 warmups, 12 runs per route):** HYBRID median/p95 **556.84/594.74 ms**; PARQUET_ONLY **613.35/926.99 ms** (~10% slower at the median; p95 is noisy).
  - **Next:** This is a correctness fallback. Driver-side pruning with Spark still checking rows is in progress [TBD: split-pruning follow-up PR]. Later: record per-split timestamp bounds in the writer and evaluate ranges in the companion reader.
  - **Tests:** `make test-all` on Spark 3.5.3 passed 356/360 classes. The four failures also occur on main (missing Azure credentials and an EC2-metadata S3 test), as do two failures in extra suites. No hosted CI ran on the fork.
