# Capital One demo — five-minute walkthrough

Run commands from `demo/case-search` in the [configured demo shell](https://github.com/alex-baker-cdm/indextables_spark/blob/devin/task-2-capone-support-search-demo/demo/case-search/README.md#set-up-and-run).

1. **Start live — planted incident** — `python case_search.py --jar indextables.jar live --day 2026-01-15` (~45 s).\
   “I’ll land 168,000 synthetic events so the Bot ‘C1 demo prep’ has a new day of payments to watch while we talk.”
2. **Explain the setup** — [Open the diagram](https://github.com/alex-baker-cdm/indextables_spark/blob/devin/task-7-c1-demo-walkthrough/docs/capital-one-demo/architecture.png).\
   “Raw events stay in S3; Spark builds the search index and sends only daily summaries to Snowflake.”\
   [Local Spark, 20M events](https://github.com/alex-baker-cdm/indextables_spark/blob/devin/task-2-capone-support-search-demo/demo/case-search/history/scale-benchmark.md): rare-error median **468 ms** with IndexTables vs **7,418 ms** scanning the same Parquet. [TBD: 200M EMR.]
3. **Catch the bug** — [TBD: Devin App URL and parity-probe clicks; Devin sign-in required]. Fallback: [open the IndexTables fix](https://github.com/alex-baker-cdm/indextables_spark/pull/3).\
   “The payment incident is planted; the IndexTables bug is real: the watch loop saw a mismatch [TBD: watch-loop parity probe headline pair, 2M fixture] that cleared after the fix.”
4. **Catch the optimization** — [Open PR #5](https://github.com/alex-baker-cdm/indextables_spark/pull/5).\
   “C1 demo prep tested reusing the IndexTables DataFrame plan across searches instead of rebuilding it: [TBD: PR #5 p50/p95 before → after, ≥30 iterations].”
5. **Return to the live incident** — `python case_search.py --jar indextables.jar search-events 'bank route rejected' --day 2026-01-15 --product bank`.\
   “The next tick flags 868 of 28,000 bank payments (3.10% vs 0.0966%); the matching events point to the synthetic routing release.”

“Now let’s turn from payment investigations to red teaming and Devin Security.”

### Backup

- **Rehearsal:** The Jan 15 Snowflake and IndexTables counts agree. Reset with `python case_search.py --jar indextables.jar live --reset`.
- **Completed investigation:** [Jan 14 evidence and replay](https://github.com/alex-baker-cdm/indextables_spark/pull/2): Snowflake flagged the timeout spike; IndexTables surfaced the evidence; a replay verified the fix [TBD: replay store].
- **Watch loop:** Measures and posts events by webhook. C1 demo prep decides, records why, and starts the investigation or tuning agents that open PRs.
- **Why plan reuse:** Only ~32 ms of a ~574 ms query was reader scan time; the change reuses the plan, not output rows. [Round history](https://github.com/alex-baker-cdm/indextables_spark/blob/0e4878ab/demo/case-search/history/README.md) and [raw records](https://github.com/alex-baker-cdm/indextables_spark/blob/0e4878ab/demo/case-search/history/rounds.jsonl) include the rejected PARQUET_ONLY candidate.
- **If Scott asks:** [PR #3](https://github.com/alex-baker-cdm/indextables_spark/pull/3) leaves date filtering to Spark because PARQUET_ONLY has no native timestamp fast field. On the read-only 2M-event S3 fixture, raw Parquet and HYBRID each returned 12; PARQUET_ONLY went from 0 on 0.5.5 to the same 12 records. No skipping was lost: both versions planned one split and skipped none, since the PARQUET_ONLY manifest has no timestamp bounds.
  - **Cost (fixed jar, live S3; 3 warmups, 12 runs per route):** HYBRID median/p95 **556.84/594.74 ms**; PARQUET_ONLY **613.35/926.99 ms** (~10% slower at the median; p95 is noisy).
  - **Split pruning:** [PR #6](https://github.com/alex-baker-cdm/indextables_spark/pull/6) uses persisted timestamp bounds; Spark still checks rows. On live S3 (20M rows, 14 daily splits, 40 runs per config), PARQUET_ONLY planned/skipped **1/13** vs **14/0** on #3; all routes returned the same 12 records. The fixed `dataSkippedFiles` metric now reports 13, not 0. Not a speedup: p50/p95 **662/706 ms** vs **611/731 ms** on #3. Pruning saves ~7.5 ms in Spark execution but leaves ~230 ms of fixed transaction-log work (four native calls), the bigger lever.
  - **Tests:** `make test-all` on Spark 3.5.3 passed 356/360 classes. The four failures also occur on main (missing Azure credentials and an EC2-metadata S3 test), as do two failures in extra suites. No hosted CI ran on the fork.
