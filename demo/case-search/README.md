# Payment event investigation and optimization

**Snowflake answers what changed; IndexTables helps explain why.** Spark generates synthetic app and payment events, writes Parquet to S3 and builds an IndexTables companion index. A separate Spark rollup produces 84 daily product/service rows. Only these summaries go to Snowflake, the default structured store. Raw messages and payloads never go to Snowflake.

## Set up and run

From this directory, with Python 3.10+, Java 17 and access to a private S3 demo prefix:

```sh
python -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt

curl -fLo indextables.jar https://repo.maven.apache.org/maven2/io/indextables/indextables_spark/0.5.5_spark_3.5.3/indextables_spark-0.5.5_spark_3.5.3-linux-x86_64-shaded.jar
hadoop=https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4
sdk=https://repo.maven.apache.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262
curl -fLO "$hadoop/hadoop-aws-3.3.4.jar"
curl -fLO "$sdk/aws-java-sdk-bundle-1.12.262.jar"
export CASE_SEARCH_SPARK_EXTRA_JARS="$PWD/hadoop-aws-3.3.4.jar,$PWD/aws-java-sdk-bundle-1.12.262.jar"
python -c "import duckdb; duckdb.execute('INSTALL httpfs'); duckdb.execute('INSTALL fts')"
```

The DuckDB runtime needs both signed extensions installed. If the default downloader cannot reach its repository, download the platform-specific `.duckdb_extension.gz` files for DuckDB 1.4.4 from `https://extensions.duckdb.org/v1.4.4/`, decompress them into one directory and set `DUCKDB_EXTENSION_DIR` to that directory.

For the trial account, export these values in addition to the provisioned `SNOWFLAKE_USER`, `SNOWFLAKE_PRIVATE_KEY` and `SNOWFLAKE_PRIVATE_KEY_FILE_PWD`:

```sh
export SNOWFLAKE_ACCOUNT=LRJKZKX-NT19420
export SNOWFLAKE_WAREHOUSE=COMPUTE_WH
export SNOWFLAKE_SUMMARY_TABLE=CAPONE_DEMO.PAYMENT_EVENTS_DEMO.DAILY_SUMMARY
```

Set the account explicitly if your stored environment still points to the suspended account. The adapter sends the decrypted key as DER bytes and defaults to role `DEMO_LOADER`. `rollup` replaces the rows in the configured table: use only the dedicated demo table. To rehearse without Snowflake, put `--local` before the command (e.g. `python case_search.py --local rollup`). That runs the same summary queries in DuckDB, the Snowflake stand-in, without connecting to Snowflake.

```sh
export CASE_SEARCH_SOURCE=s3://YOUR_PRIVATE_BUCKET/payment-events/your-run
python case_search.py seed --rows 2000000
python case_search.py rollup
python case_search.py build-index
```

AWS credentials use the usual boto3 chain, or `AWS_DEVIN_ACCESS_KEY_ID` / `AWS_DEVIN_SECRET_ACCESS_KEY` if set; `AWS_REGION` defaults to `us-east-1`. The prefix is immutable after seeding. The existing demo dataset is at `s3://devin-capone-support-search-438468714515/payment-events/v1`: if you have access, omit `seed` and `build-index` and just run `rollup`. The local workspace is ignored by Git.

## Live investigation

```sh
python case_search.py query summary
python case_search.py detect --output .local/alert.json
python case_search.py search-events 'processor timeout' --day 2026-01-14 --product card
python case_search.py search-events 'retry queue' --day 2026-01-14 --product card
python case_search.py search-events 'gateway upgrade' --day 2026-01-14 --product card
```

`detect` compares each product/service/day to its prior mean after at least three prior days. It alerts for a failure rate of at least 1% and at least 3× baseline. Search returns up to 12 representative raw records, including status, error code, latency and gateway payload. The alert identifies the product, service and day; the event samples provide the evidence.

Point the long-running Devin at the JSON alert as the event. Fan out three child sessions, one per hypothesis above, and ask each to report supporting **and** disconfirming evidence. Retry-queue and upgrade messages are successful events, not payment causes. The processor timeout samples show the gateway cut off a 350 ms response at 200 ms. A fix raises the demo's `gateway_timeout_ms` above 350 in `payment-service.yaml`; rerun seed/rollup/detect with `--local` under another prefix to show that the spike disappears without changing simulated latency or replacing the live Snowflake summaries. The lead opens the fix PR with before/after evidence. This is a synthetic incident and configuration, not a real processor or payment system.

## Live kickoff and decisions

The measurement loop never makes fixes or starts sessions. **C1 demo prep** receives an event, decides what to do, and dispatches investigators or tuning Devins. On the host running the loop, use the same `--work`, dataset and credentials for every command:

```sh
python case_search.py --jar indextables.jar --index-build 0.5.5 watch --interval 60
python case_search.py --jar indextables.jar live --day 2026-01-15
python case_search.py --jar indextables.jar search-events 'bank route rejected' --day 2026-01-15 --product bank
python case_search.py decide EVENT_ID --action investigate --reason 'Evidence supporting the decision' --link https://github.com/alex-baker-cdm/indextables_spark/pull/2
python case_search.py --jar indextables.jar live --reset
```

Reset clears the live release and hides that incident thread from the default dashboard without deleting its history. Use `live --reset --keep` after a real demo to reset the data while keeping that thread visible. Use **Show rehearsals** to review hidden threads and steps.

The January 15 bank routing incident is **planted**. The live command registers a separate synthetic day and builds its companion with Spark before publishing summaries; reset restores the baseline without deleting S3 data. The January 14 synthetic timeout remains available. Neither is the IndexTables bug: the released 0.5.5 PARQUET_ONLY date filter gives different IDs from raw Parquet, while HYBRID is the control. Compare `watch --once --dry-run` with released and [PR #3](https://github.com/alex-baker-cdm/indextables_spark/pull/3) JARs, passing the commit as `--index-build` for the fixed JAR.

Use `watch --dry-run` for rehearsal without sending webhook traffic. The loop reads the webhook URL and secret from SSM in `us-east-1`, under `/capone-demo/agent-webhook/`; it delivers a finding on first detection, at most once per six hours while active, and once on resolution. The [runbooks](runbooks/) describe what investigators should verify. A decision can also be written with `POST /api/decisions` and JSON `{"event_id":"…","action":"…","reason":"…","link":"https://…"}`, authenticated by the configured bearer token `DEMO_DECISION_TOKEN`.

The private dashboard is served with `python case_search.py serve --port 8700`; in Snowflake mode it reads the shared Snowflake state, so it can run on a different host from the loop. Use the authenticated Devin App link rather than opening public EC2 ingress. On EC2 install the loop unit via `sudo bash deploy/install.sh` from this directory after staging the repo and dependencies at `/opt/capone-demo` and the service environment at `/etc/capone-demo.env`. The profile needs the demo S3 prefixes and SSM read for the webhook parameters. Tag the instance `project=capone-demo` and `shutdown-after=2026-12-11`; **stop it after the meeting**. A Linux on-demand t3.xlarge in us-east-1 at roughly $0.1664/hour is roughly $4/day continuously, plus EBS and service usage.

## Benchmark and rounds

The meeting dashboard runs on EC2 as `capone-demo-dashboard.service`, bound to loopback only. From a laptop with the AWS CLI, the Session Manager plugin, and AWS sign-in authorized for this instance, keep this tunnel open:

```sh
aws ssm start-session --region us-east-1 --target i-0981094e9f6daa92a --document-name AWS-StartPortForwardingSession --parameters '{"portNumber":["8711"],"localPortNumber":["18711"]}'
```

Open [http://127.0.0.1:18711](http://127.0.0.1:18711). No Devin session or public inbound port is needed.

```sh
python case_search.py bench --iterations 9 --output .local/benchmark.json
python case_search.py round optimized.yaml --iterations 9 --history .local/history --output .local/round.json
```

The default YAML routes raw text to IndexTables and summaries to the structured store, with no IndexTables prewarm and DuckDB using one thread. The competitors for text are IndexTables with phrase indexing, a plain DuckDB LIKE scan over S3 and DuckDB FTS (a **local analogue**, not a measurement of Snowflake Search Optimization). Benchmark also reports the configured mapping separately when it differs from the text mapping. FTS derives a local inverted index using event IDs and messages; its staging table is dropped. On this controlled fixture token conjunction and phrase substring are checked against identical sorted IDs, not assumed equivalent in general.

The benchmark does one untimed parity pass per variant, then interleaves queries in seeded order. It reports nearest-rank p95 and mean client-side wall time; startup, build and warm-up are excluded. The summary reference is independently aggregated from raw S3 data. Text results must match plain LIKE exactly. The fastest label considers only matching routes, without a preference for IndexTables. Treat these as warm-query observations, not capacity or production guarantees. Run finalists serially on an otherwise idle machine so parallel workers do not skew each other's timing.

**Estimated USD/day per query type** = mean elapsed seconds × configured queries/day × assumed USD/hour ÷ 3,600. The local FTS candidate adds measured DuckDB file GB × assumed $0.023/GB-month ÷ 30. Rates are scenario inputs, not bills or quotes; common lake storage, companion index storage, requests, idle warehouse time, build/refresh and Snowflake minimum billing are not modeled.

A round accepts one YAML override or a trusted git patch against the Python files in this directory. It benchmarks baseline and candidate in separate processes/workspaces, without changing the checkout. It rejects parity failures and holds the dataset and cost assumptions fixed; a candidate is kept only if it improves combined p95 or estimated cost without worsening the other. The round does not apply or deploy the winner. Pass `--pr URL` when known. JSONL records result sets' parity, timings, comparison and decision; Markdown shows the trend.

Each new slow pattern/alert starts a round. Parallel Devin sessions test one hypothesis each; the lead serially reruns finalists, opens a PR for the winner, and keeps rejected results in history. Repeat over hours to build a real trend, not a fabricated week of runs. Session orchestration is manual; no Devin API key is required. Spark jobs, not candidate bots, own index construction and rollups.

From round 2 onward, FTS remains a measured comparator, even if it is fastest, but cannot be kept as a route because it materializes raw messages in a structured store. Round 1 is unchanged. To test a lake-only candidate, run `python case_search.py round candidates/<file>.yaml`:

| Candidate | Tests |
| --- | --- |
| `scoped-timeout-search.yaml` | Pushes date/product filters into the IndexTables SQL for the same scoped workload measured in both variants. Baseline filters the collected rows in Python. |
| `parquet-fastfields.yaml` | Uses a separately built Parquet-only fast-field companion. An operator runs `build-index --mode text` with a full router config set to `fastfields: parquet_only` before the round; the round never builds an index. |
| `prewarm-index.yaml` | Prewarms the existing companion; benchmark excludes prewarm time and measures steady-state requests. |
| `snowflake-result-cache.yaml` | Allows Snowflake to reuse unchanged summary results in its own session. Run against Snowflake, not `--local`; it does not change warehouse settings or shared tables. |

The demo companion has one split, so a split-merge candidate would be a no-op on this fixture.

See the [recorded rehearsal round](history/README.md) and its [raw measurements](history/rounds.jsonl). This is one observed round, not a production recommendation or a long-running history yet.

## Benchmark scope

For a like-for-like scale test use `scale_benchmark.py`. Both routes run in one Spark session and return the same count, ID sum and ID bounds. Use an unused prefix for `--prepare`; preparation is a Spark operator job, not an optimization candidate. On EMR with Spark 3.5.x / Scala 2.12 and x86-64, from this directory on the primary node:

```sh
python3 -m pip install --user boto3 duckdb PyYAML
export AWS_REGION=us-east-1
base=s3://YOUR_PRIVATE_BUCKET/payment-events/emr-rehearsal
jar=https://repo.maven.apache.org/maven2/io/indextables/indextables_spark/0.5.5_spark_3.5.3/indextables_spark-0.5.5_spark_3.5.3-linux-x86_64-shaded.jar
curl -fLo indextables.jar "$jar"
for rows in 2000000 20000000 200000000; do
  spark-submit --master yarn --deploy-mode client --jars "$PWD/indextables.jar" \
    scale_benchmark.py --master yarn --source "$base/$rows" --rows "$rows" \
    --prepare --output "$base/results/$rows.json"
done
```

Use the cluster instance profile (or provisioned AWS credentials) and EMR's S3A dependencies. For local mode, set `CASE_SEARCH_SPARK_EXTRA_JARS` as above and pass `--jar indextables.jar`; the default master is `local[4]`. The existing 2M fixture can be reused by omitting `--prepare`.

### Run the wide-event experiment on EMR

For the separate wide-event fixture, stage the following under a fresh S3 prefix
accessible to the cluster's instance profile. Do not overwrite the narrow
benchmark fixture.

```bash
tar -czf case-search.tar.gz demo/case-search/{wide_payment_events,engines,case_search,scale_benchmark,build_emr_wide,benchmark_emr_wide,wide_event_metrics}.py \
    demo/case-search/{agent_state,dashboard,delivery,live_release,watcher}.py \
    demo/case-search/WideMetrics.java demo/support-search/sources.py
aws s3 cp case-search.tar.gz "$base/artifacts/case-search.tar.gz"
aws s3 cp demo/case-search/run-emr-wide.sh "$base/artifacts/run-emr-wide.sh"
aws s3 cp indextables.jar "$base/artifacts/indextables.jar"
```

On the EMR primary, run `bash run-emr-wide.sh "$base" generate 55000000 400`
and inspect `55000000/manifest.json` for the actual compressed size. Run
`build 55000000 HYBRID` and `build 55000000 DISABLED` using the same runner
and base. The benchmark stages take
`benchmark 55000000 <HYBRID|DISABLED> <explicit|default> warm`, or
`benchmark 55000000 <mode> <cache> cold rare_error common_scoped row payment_id sum`.
Run them on four executor nodes. The explicit path assumes `/mnt/tmp` is
writable and on instance storage, as on the NVMe EMR nodes used here.
Compile and stage the metrics helper using a JDK 9+ before running the benchmark:

```bash
mkdir -p classes
javac --release 8 -cp "indextables.jar:$SPARK_HOME/jars/*" -d classes demo/case-search/WideMetrics.java
jar cf wide-metrics.jar -C classes .
aws s3 cp wide-metrics.jar "$base/artifacts/wide-metrics.jar"
```

Cold uses one fresh Spark application per query and trial. Set
`WIDE_COLD_TRIALS=0,1,2,3,4` for five independent cold trials.
Warm runs explicitly prewarm term dictionaries, postings, and fast fields.
If PREWARM does not return, use the `repeat` phase instead: it runs one
untimed pair per query before the timed pairs and alternates engine order.
Native object-storage bytes and Hadoop S3A bytes are instrumented counters;
they do not count local cache reads or uninstrumented storage paths. Spark
executor CPU comes from successful task metrics. Setup, prewarming, and
metric snapshots are excluded from per-query timing and task CPU.

### Run the original scale benchmark as an EMR step

Use EMR 7.6.0 (Spark 3.5.3) on x86-64. From the repository root, stage the harness at a fresh private prefix in the cluster's region. The cluster instance profile needs read/write access to that prefix; don't copy access keys to the cluster. The primary node needs network access to the Python package index.

```sh
base=s3://YOUR_PRIVATE_BUCKET/payment-events/emr-scale-run
work=$(mktemp -d)
jar=https://maven-central.storage-download.googleapis.com/maven2/io/indextables/indextables_spark/0.5.5_spark_3.5.3/indextables_spark-0.5.5_spark_3.5.3-linux-x86_64-shaded.jar
curl -fLo "$work/indextables.jar" "$jar"
git archive --format=tar.gz -o "$work/case-search.tar.gz" HEAD \
  demo/case-search/case_search.py demo/case-search/engines.py \
  demo/case-search/agent_state.py demo/case-search/dashboard.py demo/case-search/delivery.py \
  demo/case-search/live_release.py demo/case-search/watcher.py \
  demo/case-search/scale_benchmark.py demo/support-search/sources.py
aws s3 cp "$work/" "$base/artifacts/" --recursive
aws s3 cp demo/case-search/run-emr-scale.sh "$base/artifacts/run-emr-scale.sh"
```

On the primary node, or via `command-runner.jar` with `ActionOnFailure=TERMINATE_CLUSTER`, run the following shell command with `base` set to the same prefix:

```sh
runner=$(mktemp)
aws s3 cp "$base/artifacts/run-emr-scale.sh" "$runner" && \
  bash "$runner" "$base" 2000000 20000000 200000000
```

The step runs serially and writes one JSON per successful scale under `results/`. Configure the cluster to terminate after the step or give it an idle timeout as a backstop. Download the results before deleting the benchmark prefix.

Live Snowflake raw text benchmark variants are **not run**: raw events do not belong in Snowflake under the approved design. Adding Search Optimization to summaries would not test raw text, and Snowflake external Parquet tables do not support Search Optimization. A Snowflake raw-search experiment would require a separately approved data placement/catalog path and Enterprise Search Optimization support.

```sh
python -m unittest -v
```
