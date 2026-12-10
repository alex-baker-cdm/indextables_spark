# summary anomaly

Clone the event’s repo and commit, use the documented Snowflake env and IndexTables JAR with the event’s dataset, and run `python case_search.py detect --output .local/alert.json`; confirm the day, product, attempts, failures and prior baseline. Search the indicated window with `python case_search.py search-events '<phrase>' --day <day> --product <product>`; count matching failed and successful events, compare at least one competing explanation, and bring back the specific release, error code, and disconfirming evidence. Preserve the planted label and record your conclusion through the event’s decision command.

## January 15 · planted bank payments spike

Clone `https://github.com/alex-baker-cdm/indextables_spark`, branch `devin/task-2-capone-support-search-demo`. In `demo/case-search`, use Java 17, activate a Python venv, and install `requirements.txt`. Follow the [README setup](../README.md) for the Hadoop and AWS SDK jars. Prefer the Linux PR #3 jar built at commit `13055d1bffe7e10160554748f5efd3a2248a0a3e` (ask the dispatcher for the existing artifact if not already on your machine); the released jar from the README also supports these HYBRID searches. Use provisioned AWS credentials with read access to the demo S3 bucket, or the EC2 instance profile; S3A selects that profile automatically when boto3 uses it. Use the provisioned Snowflake key pair and explicitly export:

```sh
export SNOWFLAKE_ACCOUNT=LRJKZKX-NT19420 SNOWFLAKE_WAREHOUSE=COMPUTE_WH
export SNOWFLAKE_SUMMARY_TABLE=CAPONE_DEMO.PAYMENT_EVENTS_DEMO.DAILY_SUMMARY
release=s3://devin-capone-support-search-438468714515/payment-events/v1-live-release-v1-2026-01-15
```

Read the event's attempts, failures, rate and baseline first. Search the **release target directly** so you do not need the operator’s local release marker. Run only the assigned lead; these are read-only searches, not a request to run `live`, `reset`, or build an index.

| Lead | Exact command | Evidence to report |
| --- | --- | --- |
| 1 · Routing configuration release | `python case_search.py --source "$release" --jar indextables.jar search-events 'bank route rejected' --day 2026-01-15 --product bank` | Expect 840 matches. Confirm with representative `BANK_ROUTE_REJECTED` failure records and `bank-route-v2` in their payload. |
| 2 · Processor timeout | `python case_search.py --source "$release" --jar indextables.jar search-events 'processor timeout' --day 2026-01-15 --product bank` | Rule out the Jan 14 timeout signature if there are no matching records in the Jan 15 bank window. |
| 3 · Retry queue | `python case_search.py --source "$release" --jar indextables.jar search-events 'retry queue' --day 2026-01-15 --product bank` | Rule out the retry-queue signature if there are no matching records in the Jan 15 bank window. |

Post back with the **original event ID**, without `--source "$release"` (the event belongs to the baseline dataset):

```sh
python case_search.py finding "$EVENT_ID" --lead "$LEAD" --verdict "$VERDICT" \
  --matches "$TOTAL_MATCHES" --summary "$SUMMARY" --session "$SESSION_URL"
```

Use `confirmed` or `ruled_out`; pass the uncapped total from `search-events` as `--matches`. Keep `--summary` under 15 words with the match count first, e.g. “840 matches: bank-route-v2 rejected payments after the routing release” or “0 matches for processor timeout”. Optionally add `--link "$EVIDENCE_URL"`. C1 demo prep records the conclusion after reviewing all three.
