# Capital One demo — five-minute walkthrough

Run commands from `demo/case-search` in the [configured demo shell](https://github.com/alex-baker-cdm/indextables_spark/blob/devin/task-2-capone-support-search-demo/demo/case-search/README.md#set-up-and-run).

**Timing:** Start the live run in beat 1; the dress-rehearsal investigation took ~2 min from alert to verdicts, so beats 2–4 give it time before you return in beat 5.

1. **Start live — planted incident** — `python case_search.py --jar indextables.jar live --day 2026-01-15` (~25–45 s).\
   “I’ll land 168,000 synthetic events while we talk; the C1 demo prep Bot is our long-running agent and stays on duty throughout the demo.”
2. **Explain the setup** — [Open the storage diagram](https://github.com/alex-baker-cdm/indextables_spark/blob/devin/task-7-c1-demo-walkthrough/docs/capital-one-demo/storage.png).\
   “Raw events stay in S3, searchable through the IndexTables index Spark builds. Only daily summaries go to Snowflake. In our realistic test, the rare search read 55 megabytes instead of 22.6 gigabytes.”
3. **Catch the real bug** — [Open the Snowflake-backed dashboard](https://capone-payment-events-ops--vssay198.preview.devinapps.com) (Devin sign-in). Show **Search parity and reconciliation**, then **Platform events and Devin decisions**.\
   “Our demo search found nothing in one index mode. The incident is planted; the IndexTables bug is real. We fixed it test-first. The watch loop now checks parity; on the released jar it reproduced zero versus 480 raw matches.”
4. **Reuse transaction-log listings** — [Open PR #7](https://github.com/alex-baker-cdm/indextables_spark/pull/7); briefly point to the [Snowflake service speedup (PR #10)](https://github.com/alex-baker-cdm/indextables_spark/pull/10) in **Measured optimization history**.\
   “Pruning cut 14 splits to one without speeding up typical searches. Profiling found four listings took about 230 milliseconds. A longer cache TTL didn’t help. Reusing the listing cut four calls to two: on 20 million rows, median search fell from 664 to 400 milliseconds, with identical results.”
5. **Return to the live incident** — `python case_search.py --jar indextables.jar search-events 'bank route rejected' --day 2026-01-15 --product bank` → `840 matches (showing 12)`.\
   “This is event-driven: the alert prompts C1 demo prep to start three Devins in parallel. Once all three report, the Bot records the conclusion: 840 of the 868 failures were routing rejections.”

“Think of the watch loop’s measured event as a VulnHunter finding. The Bot decides what to investigate, sends Devins down separate leads, and uses a failing test to reproduce the bug before fixing it: that’s triage and validation. The pull request puts the proposed fix and evidence in front of a human reviewer; we’d like to partner on red teaming and Devin Security, starting with one approved repo and keeping merge decisions with your team.”

### Likely questions

- **Is the incident real?** No. The payment events are synthetic; the IndexTables bug is real. [Incident runbook](https://github.com/alex-baker-cdm/indextables_spark/blob/devin/task-2-capone-support-search-demo/demo/case-search/runbooks/summary_anomaly.md)
- **How was the bug found?** On the local seed, the demo’s date-filtered search returned zero in one index mode vs 20 uncapped matches in raw Parquet. The test-first fix followed; the watch loop later reproduced zero vs 480 on the released jar using the 2M-row S3 fixture. [Bug fix](https://github.com/alex-baker-cdm/indextables_spark/pull/3)
- **What does the timestamp fix cover?** Standalone ranges and top-level `AND` conditions on PARQUET_ONLY companions. Ranges under `OR` or `NOT` still go native and can return wrong rows. [PR #3](https://github.com/alex-baker-cdm/indextables_spark/pull/3)
- **Why didn’t pruning improve typical search time?** It reduced scan work but didn’t remove the repeated transaction-log listings. [Listing reuse](https://github.com/alex-baker-cdm/indextables_spark/pull/7)
- **Did listing reuse help on staging?** Four listings fell to two and median search took **515 vs 750 ms** over 18 searches per revision, with identical event IDs and zero S3 LIST requests for the transaction log on both revisions. [PR #7 staging evidence](https://github.com/alex-baker-cdm/indextables_spark/pull/7#issuecomment-7580078793)
- **Does IndexTables beat a scan?** Spark won on the narrow fixture, where it could use dictionaries. On a rerun with realistic text, IndexTables read **55 MB vs 22.6 GB** for the rare phrase: **8.0 vs 16.9 s** cold and **0.39 vs 14.3 s** warm (p50). [Benchmark](https://github.com/alex-baker-cdm/indextables_spark/pull/8)
- **What about aggregates?** Profiling the 93 s checksum pointed to HYBRID fast-field rebuilds. On the wider fixture, `FASTFIELDS MODE DISABLED` cut the cold checksum from **21.3 to 3.5 s**, still behind Spark (**3.0 s**). Spark also won cold SUM-only in both modes (about **3.0 vs 3.4 s**). [Benchmark](https://github.com/alex-baker-cdm/indextables_spark/pull/8)
- **What does the count fix cover?** With no matches, global pushed `COUNT(*)` and standalone pushed `COUNT(column)` return zero; the latter also returns zero if every matching value is NULL. [PR #9](https://github.com/alex-baker-cdm/indextables_spark/pull/9)
- **What does warm mean?** HYBRID used five timed repeats after one untimed pair warmed the NVMe L2 cache (110 hits, no misses or rebuilds on the checksum); DISABLED followed a completed `PREWARM`. [Benchmark](https://github.com/alex-baker-cdm/indextables_spark/pull/8)
- **What if the live investigation stalls?** Select **Show rehearsals → Older rehearsals** and expand **Dec 9, 7:02 PM PT · Payment failure spike · bank, Jan 15 — Cause found: bank routing release (840 of 868 failures) (rehearsal)** for the three findings (840 / 0 / 0), conclusion and reset.
- **What if `decide` errors?** Check the timeline before re-running it; writes aren’t automatically retried. [Service change](https://github.com/alex-baker-cdm/indextables_spark/pull/10)
- **What if the dashboard is down?** With AWS sign-in and the Session Manager plugin, run `aws ssm start-session --region us-east-1 --target i-0981094e9f6daa92a --document-name AWS-StartPortForwardingSession --parameters '{"portNumber":["8711"],"localPortNumber":["18711"]}'`, then open [the EC2 dashboard](http://127.0.0.1:18711). Tested from the demo machine only.

[Demo reference: measurements, rehearsal and troubleshooting](https://github.com/alex-baker-cdm/indextables_spark/blob/devin/task-7-c1-demo-walkthrough/docs/capital-one-demo/reference.md)
