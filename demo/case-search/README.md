# Payment event investigation and optimization

**Snowflake answers what changed; IndexTables helps explain why.** Spark generates synthetic app and payment events, writes Parquet to S3 and builds an IndexTables companion index. A separate Spark rollup produces 84 daily product/service rows. Only these summaries go to Snowflake; DuckDB serves them locally by default as the labelled Snowflake stand-in. Raw messages and payloads never go to Snowflake.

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

Point the long-running Devin at the JSON alert as the event. Fan out three child sessions, one per hypothesis above, and ask each to report supporting **and** disconfirming evidence. Retry-queue and upgrade messages are successful events, not payment causes. The processor timeout samples show the gateway cut off a 350 ms response at 200 ms. A fix raises the demo's `gateway_timeout_ms` above 350 in `payment-service.yaml`; rerun seed/rollup/detect under another prefix and show that the spike disappears without changing the underlying simulated latency. The lead opens the fix PR with before/after evidence. This is a synthetic incident and configuration, not a real processor or payment system.

## Background optimization

```sh
python case_search.py bench --iterations 9 --output .local/benchmark.json
python case_search.py round optimized.yaml --iterations 9 --history .local/history --output .local/round.json
```

The default YAML routes raw text to IndexTables and summaries to the structured store, with no IndexTables prewarm and DuckDB using one thread. The competitors for text are IndexTables with phrase indexing, a plain DuckDB LIKE scan over S3 and DuckDB FTS (a **local analogue**, not a measurement of Snowflake Search Optimization). Benchmark also reports the configured mapping separately when it differs from the text mapping. FTS derives a local inverted index using event IDs and messages; its staging table is dropped. On this controlled fixture token conjunction and phrase substring are checked against identical sorted IDs, not assumed equivalent in general.

The benchmark does one untimed parity pass per variant, then interleaves queries in seeded order. It reports nearest-rank p95 and mean client-side wall time; startup, build and warm-up are excluded. The summary reference is independently aggregated from raw S3 data. Text results must match plain LIKE exactly. The fastest label considers only matching routes, without a preference for IndexTables. Treat these as warm-query observations, not capacity or production guarantees. Run finalists serially on an otherwise idle machine so parallel workers do not skew each other's timing.

**Estimated USD/day per query type** = mean elapsed seconds × configured queries/day × assumed USD/hour ÷ 3,600. The local FTS candidate adds measured DuckDB file GB × assumed $0.023/GB-month ÷ 30. Rates are scenario inputs, not bills or quotes; common lake storage, companion index storage, requests, idle warehouse time, build/refresh and Snowflake minimum billing are not modeled.

A round accepts one YAML override or a trusted git patch against the Python files in this directory. It benchmarks baseline and candidate in separate processes/workspaces, without changing the checkout. It rejects parity failures and holds the dataset and cost assumptions fixed; a candidate is kept only if it improves combined p95 or estimated cost without worsening the other. The round does not apply or deploy the winner. Pass `--pr URL` when known. JSONL records result sets' parity, timings, comparison and decision; Markdown shows the trend.

Each new slow pattern/alert starts a round. Parallel Devin sessions test one hypothesis each (e.g. router, IndexTables cache or DuckDB thread budget); the lead serially reruns finalists, opens a PR for the winner, and keeps rejected results in history. Repeat over hours to build a real trend, not a fabricated week of runs. Session orchestration is manual; no Devin API key is required. Spark jobs, not candidate bots, own index construction and rollups.

See the [recorded rehearsal round](history/README.md) and its [raw measurements](history/rounds.jsonl). This is one observed round, not a production recommendation or a long-running history yet.

## Optional live Snowflake

Use a copy of `router.yaml` with `structured: snowflake`, and pass it as `--config PATH` before the command. Use the X-Small warehouse and `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_WAREHOUSE`, `SNOWFLAKE_PRIVATE_KEY` and `SNOWFLAKE_PRIVATE_KEY_FILE_PWD`. The adapter decrypts the PEM and sends DER bytes; role defaults to `DEMO_LOADER`. Set `SNOWFLAKE_SUMMARY_TABLE=HEPPNER_DEMO.PAYMENT_EVENTS_DEMO.DAILY_SUMMARY`; the new schema in that existing database must be provisioned by a role with permission. Never point this at a shared table: `rollup` replaces the summary rows. Account suspension (000666) is reported explicitly. This adapter was not verified against a live account.

Live Snowflake raw text benchmark variants are **not run**: raw events do not belong in Snowflake under the approved design. Adding Search Optimization to summaries would not test raw text, and Snowflake external Parquet tables do not support Search Optimization. A Snowflake raw-search experiment would require a separately approved data placement/catalog path and Enterprise Search Optimization support.

```sh
python -m unittest -v
```
