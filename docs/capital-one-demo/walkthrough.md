# Capital One demo — five-minute walkthrough

Run commands from `demo/case-search` in the [configured demo shell](https://github.com/alex-baker-cdm/indextables_spark/blob/devin/task-2-capone-support-search-demo/demo/case-search/README.md#set-up-and-run).

1. **Start live — planted incident** — `python case_search.py --jar indextables.jar live --day 2026-01-15` (~45 s).\
   “I’ll land 168,000 synthetic events while we talk; the C1 demo prep Bot is our long-running agent and stays on duty throughout the demo.”
2. **Explain the setup** — [Open the diagram](https://github.com/alex-baker-cdm/indextables_spark/blob/devin/task-7-c1-demo-walkthrough/docs/capital-one-demo/architecture.png).\
   “Raw events stay in S3; Spark builds the search index and sends only daily summaries to Snowflake.”
3. **Catch the real bug** — [Open the Snowflake-backed dashboard](https://capone-payment-events-ops--vssay198.preview.devinapps.com) (Devin sign-in). Show **Search parity and reconciliation**, then **Platform events and Devin decisions**.\
   “The same search found nothing through the index in one mode and 480 matches in the raw files. The payment incident is planted; the IndexTables bug is real. This is event-driven: the watch loop posts the mismatch and C1 demo prep acts on it.”
4. **Catch the optimization** — [Open PR #5](https://github.com/alex-baker-cdm/indextables_spark/pull/5).\
   “The typical search took about one-fifth as long. Spark reused the IndexTables plan, not the results, and returned the same matches.”
5. **Return to the live incident** — `python case_search.py --jar indextables.jar search-events 'bank route rejected' --day 2026-01-15 --product bank`.\
   “The alert flagged 868 of 28,000 bank payments, and the raw events point to the synthetic routing release. In the Jan 14 rehearsal, three Devins worked in parallel, each checking a different lead.”

“Think of the watch loop’s measured event as a VulnHunter finding. The Bot decides what to investigate, sends Devins down separate leads, and uses a failing test to reproduce the bug before fixing it: that’s triage and validation. The pull request puts the proposed fix and evidence in front of a human reviewer; we’d like to partner on red teaming and Devin Security, starting with one approved repo and keeping merge decisions with your team.”

### Backup

- **Rehearsal:** The Jan 15 Snowflake and IndexTables counts agree. Reset with `python case_search.py --jar indextables.jar live --reset`.
- **Completed investigation:** The [Jan 14 timeout replay](https://github.com/alex-baker-cdm/indextables_spark/pull/2) with the 500 ms setting ran on Snowflake: 23/23,810 failures (0.0966%), no alerts.
- **Watch loop:** On tagged EC2, the loop posted the mismatch by webhook; C1 demo prep recorded `open_bug` with [PR #3](https://github.com/alex-baker-cdm/indextables_spark/pull/3). The loop re-probed on that jar and resolved at 480/480. The [same probe rejected PARQUET_ONLY in round 2](https://github.com/alex-baker-cdm/indextables_spark/blob/0e4878ab/demo/case-search/history/README.md).
- **Why plan reuse:** Saves mostly Catalyst optimization and physical planning (~340 ms). No results are cached; a transaction-log version change rebuilds the plan.
- **Optimization numbers:** 30 interleaved samples, identical IDs: p50 **581 → 115 ms**; p95 **797 → 142 ms**.
- **Scale (measured):** [Local Spark, 20M rows](https://github.com/alex-baker-cdm/indextables_spark/blob/devin/task-2-capone-support-search-demo/demo/case-search/history/scale-benchmark.md): rare-error p50 **468 ms** with IndexTables vs **7,418 ms** scanning the same Parquet. At 200M on EMR (20 samples/query), Spark scan vs IndexTables p50: ID lookup **1,729 vs 92,849 ms**; rare phrase **1,532 vs 2,071 ms**; scoped common phrase **3,693 vs 3,834 ms**. Counts matched. **IndexTables did not beat a plain Spark scan on this cluster.**
  - EMR 7.6.0 / Spark 3.5.3, 1× m5.xlarge + 2× m5.2xlarge, IndexTables 0.5.5; 3.24 GB Parquet in 200 files; 9.08 GB index in 49 splits, built in 477 s. [Benchmark report](https://github.com/alex-baker-cdm/indextables_spark/blob/4b30134e13e52703ed82afc5e2ce36a73ef91017/demo/case-search/history/scale-benchmark.md#aws-emr-baseline-configuration) and [raw 200M results](https://github.com/alex-baker-cdm/indextables_spark/blob/4b30134e13e52703ed82afc5e2ce36a73ef91017/demo/case-search/history/scale-benchmark-emr-200m.json). The cause of the slow ID lookup is unconfirmed.
- **If Scott asks:** The uncapped 2M-row S3 probe searches “processor timeout”, product `card`, with `ts` in `[2026-01-14, 2026-01-15)`. Raw Parquet and HYBRID match 480 IDs; PARQUET_ONLY returns 0 on 0.5.5 and the same 480 IDs with either PR #3 (`13055d1b`) or PR #6. PR #3 leaves date filtering to Spark because PARQUET_ONLY lacks a native timestamp fast field. No skipping was lost on the original single-split fixture: its manifest had no timestamp bounds.
  - **Cost (fixed jar, live S3; 3 warmups, 12 runs per route):** HYBRID median/p95 **556.84/594.74 ms**; PARQUET_ONLY **613.35/926.99 ms** (~10% slower at the median; p95 is noisy).
  - **Split pruning:** [PR #6](https://github.com/alex-baker-cdm/indextables_spark/pull/6) uses persisted timestamp bounds; Spark still checks rows. On live S3 (20M rows, 14 daily splits, 40 runs/config), PARQUET_ONLY planned/skipped **1/13** vs **14/0**; this timing run compared only the first 12 displayed records. The fixed `dataSkippedFiles` reports 13, not 0. Not a speedup: p50/p95 **662/706 ms** vs **611/731 ms**. Pruning saved ~7.5 ms in Spark execution; ~230 ms of fixed transaction-log work remains.
  - **Tests:** `make test-all` on Spark 3.5.3 passed 356/360 classes. The four failures also occur on main (missing Azure credentials and an EC2-metadata S3 test), as do two failures in extra suites. No hosted CI ran on the fork.
