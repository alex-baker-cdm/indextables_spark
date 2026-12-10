# Spark Parquet scan versus IndexTables

Both paths query the same synthetic S3 Parquet using Spark 3.5.3 and the IndexTables 0.5.5 companion. We alternate engine order and measure five warm-session samples per query after a parity/warm-up execution. Each query returns the same count, sum, minimum and maximum of event IDs; this is a bounded correctness check, not exact set equality. Nearest-rank p95 is the maximum at five samples. These are local Spark measurements, not a Spark cluster or a concurrency test.

| Rows | Query | Spark Parquet p50 / p95 (ms) | IndexTables p50 / p95 (ms) | Matches |
| ---: | --- | ---: | ---: | ---: |
| 2,000,000 | Payment ID | 1,932.158 / 2,258.161 | 538.385 / 1,275.115 | 1 |
| 2,000,000 | Rare processor timeout | 2,905.908 / 2,988.182 | 374.576 / 390.843 | 480 |
| 2,000,000 | Common phrase, day + product | 3,232.473 / 8,569.103 | 477.640 / 587.539 | 47,134 |

At 2M, IndexTables is already faster across these three queries on this machine. The smallest tested size is **not** a measured crossover; comparing with a co-located Spark cluster, changing storage layout or selectivity, or using smaller files can change the result. The local run shared the machine with other demo work, including the 20M fixture writer during the common-phrase timing; the common-phrase p95 is especially noisy.

The [2M raw results](scale-benchmark-2m.json) reused the original eight-file fixture: **31,069,745 bytes of Parquet**, **81,754,852 bytes of companion data**, and **25,158 ms** reported by the earlier Spark companion build (1 split). Spark reported 8 selected files and 31,069,745 bytes of file lengths for all Parquet scans, not actual transferred bytes. IndexTables exposed output-row count but not comparable file or byte counters on the scan node.

## Snowflake estimate, not a benchmark

At an illustrative **$23 per decimal TB-month**, assuming Snowflake's compressed table takes the same space as the compressed S3 files and its search access path takes as much space again, 2M events would cost about **$0.00143/month** in storage, half table and half search access path. Search optimization build and maintenance also consume serverless credits. As an illustrative sensitivity, at $3/credit, 0.1 credit per month adds $0.30/month and 1 credit adds $3/month; no credit estimate was measured and this excludes warehouse query compute. Actual compression, access-path size, ingestion churn and prices vary. No raw events were loaded into Snowflake.
