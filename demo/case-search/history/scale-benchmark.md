# Spark Parquet scan versus IndexTables

Both paths query the same synthetic S3 Parquet using Spark 3.5.3 and the IndexTables 0.5.5 companion. We alternate engine order and measure 30 warm-session samples per route and query after a parity/warm-up execution. Each query returns the same count, sum, minimum and maximum of event IDs; this is a bounded correctness check, not exact set equality. Nearest-rank p95 uses the 29th ordered observation. These are local Spark measurements, not a Spark cluster or a concurrency test.

| Rows | Query | Spark Parquet p50 / p95 (ms) | IndexTables p50 / p95 (ms) | Matches |
| ---: | --- | ---: | ---: | ---: |
| 2,000,000 | Payment ID | 1,968.579 / 2,500.123 | 577.580 / 650.552 | 1 |
| 2,000,000 | Rare processor timeout | 2,926.181 / 3,721.780 | 440.345 / 510.338 | 480 |
| 2,000,000 | Common phrase, day + product | 3,286.904 / 3,772.703 | 511.202 / 691.937 | 47,134 |
| 20,000,000 | Payment ID | 7,004.409 / 9,960.467 | 543.057 / 780.958 | 1 |
| 20,000,000 | Rare processor timeout | 7,336.495 / 8,346.592 | 431.827 / 586.269 | 4,780 |
| 20,000,000 | Common phrase, day + product | 10,696.522 / 17,810.407 | 770.781 / 1,166.396 | 471,364 |

At 2M, IndexTables is already faster across these three queries on this machine. The smallest tested size is **not** a measured crossover; comparing with a co-located Spark cluster, changing storage layout or selectivity, or using smaller files can change the result. The 2M run shared the machine with other demo work.

The [2M raw results](scale-benchmark-2m.json) reused the original eight-file fixture: **31,069,745 bytes of Parquet**, **81,754,852 bytes of companion data**, and **25,158 ms** reported by the earlier Spark companion build (1 split). Spark reported 8 selected files and 31,069,745 bytes of file lengths for all Parquet scans, not actual transferred bytes. IndexTables exposed output-row count but not comparable file or byte counters on the scan node.

The [20M raw results](scale-benchmark-20m.json) used **308,789,906 bytes of Parquet** across 20 files and **883,422,305 bytes of companion data**. The earlier build reported **94,380 ms** for five splits. The unpartitioned Parquet path selected all 20 files for all three queries; the selected file lengths do not represent transferred bytes. IndexTables median latency was 13–17× lower than the unindexed scan at 20M on this fixture. The 200M run was assigned to the separate EMR benchmark and was not attempted locally.

## Snowflake estimate, not a benchmark

At an illustrative **$23 per decimal TB-month**, assuming Snowflake's compressed table takes the same space as the compressed S3 files and its search access path takes as much space again, 2M events would cost about **$0.00143/month** in storage, half table and half search access path. Search optimization build and maintenance also consume serverless credits. As an illustrative sensitivity, at $3/credit, 0.1 credit per month adds $0.30/month and 1 credit adds $3/month; no credit estimate was measured and this excludes warehouse query compute. Actual compression, access-path size, ingestion churn and prices vary. No raw events were loaded into Snowflake.

With the same assumptions, storage is about **$0.01420/month** at 20M (measured bytes), or **$0.142/month** at 200M (10× the 20M bytes, not measured).
