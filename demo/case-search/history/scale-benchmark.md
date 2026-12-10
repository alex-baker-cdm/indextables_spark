# Spark Parquet scan versus IndexTables

Both paths query the same synthetic S3 Parquet using Spark 3.5.3 and the IndexTables 0.5.5 companion. We alternate engine order and measure five warm-session samples per query after a parity/warm-up execution. Each query returns the same count, sum, minimum and maximum of event IDs; this is a bounded correctness check, not exact set equality. Nearest-rank p95 is the maximum at five samples. These are local Spark measurements, not a Spark cluster or a concurrency test.

| Rows | Query | Spark Parquet p50 / p95 (ms) | IndexTables p50 / p95 (ms) | Matches |
| ---: | --- | ---: | ---: | ---: |
| 2,000,000 | Payment ID | 1,932.158 / 2,258.161 | 538.385 / 1,275.115 | 1 |
| 2,000,000 | Rare processor timeout | 2,905.908 / 2,988.182 | 374.576 / 390.843 | 480 |
| 2,000,000 | Common phrase, day + product | 3,232.473 / 8,569.103 | 477.640 / 587.539 | 47,134 |
| 20,000,000 | Payment ID | 6,989.400 / 8,975.875 | 526.915 / 545.202 | 1 |
| 20,000,000 | Rare processor timeout | 7,417.535 / 7,854.070 | 468.078 / 514.083 | 4,780 |
| 20,000,000 | Common phrase, day + product | 9,984.377 / 10,292.207 | 745.670 / 958.351 | 471,364 |

At 2M, IndexTables is already faster across these three queries on this machine. The smallest tested size is **not** a measured crossover; comparing with a co-located Spark cluster, changing storage layout or selectivity, or using smaller files can change the result. The local run shared the machine with other demo work, including the 20M fixture writer during the common-phrase timing; the common-phrase p95 is especially noisy.

The [2M raw results](scale-benchmark-2m.json) reused the original eight-file fixture: **31,069,745 bytes of Parquet**, **81,754,852 bytes of companion data**, and **25,158 ms** reported by the earlier Spark companion build (1 split). Spark reported 8 selected files and 31,069,745 bytes of file lengths for all Parquet scans, not actual transferred bytes. IndexTables exposed output-row count but not comparable file or byte counters on the scan node.

The [20M raw results](scale-benchmark-20m.json) used **308,789,906 bytes of Parquet** across 20 files and **883,422,305 bytes of companion data**. The build reported **94,380 ms** for five splits. The unpartitioned Parquet path selected all 20 files for all three queries; the selected file lengths do not represent transferred bytes. IndexTables median latency was 13–16× lower than the unindexed scan at 20M on this fixture. The 200M run was assigned to the separate EMR benchmark and was not attempted locally.

## AWS EMR: baseline configuration

EMR 7.6.0 in `us-east-1` ran Spark 3.5.3 on YARN with IndexTables 0.5.5, one on-demand `m5.xlarge` primary and two on-demand `m5.2xlarge` core nodes. For each scale, both routes read the same synthetic S3 Parquet files in the same Spark session. The parity and warm-up pass and each timed pair matched on count, sum, minimum and maximum of event IDs. The 2M and 20M measurements use five samples per route (p95 is the maximum); 200M uses 20 samples per route (nearest-rank p95 is the 19th of 20). Local medians are context, not normalized cluster comparisons.

| Rows | Query | EMR Spark Parquet p50 / p95 (ms) | EMR IndexTables p50 / p95 (ms) | Local p50 Spark / IndexTables (ms) | Matches |
| ---: | --- | ---: | ---: | ---: | ---: |
| 2M | Payment ID | 394.885 / 639.873 | 7,227.705 / 8,023.531 | 1,932.158 / 538.385 | 1 |
| 2M | Rare processor timeout | 344.522 / 430.939 | 886.904 / 981.924 | 2,905.908 / 374.576 | 480 |
| 2M | Common phrase, day + product | 393.689 / 415.357 | 941.948 / 995.588 | 3,232.473 / 477.640 | 47,134 |
| 20M | Payment ID | 766.936 / 914.467 | 14,169.997 / 15,837.625 | 6,989.400 / 526.915 | 1 |
| 20M | Rare processor timeout | 574.270 / 696.148 | 881.863 / 1,027.907 | 7,417.535 / 468.078 | 4,780 |
| 20M | Common phrase, day + product | 846.547 / 919.735 | 924.093 / 1,124.977 | 9,984.377 / 745.670 | 471,364 |
| 200M | Payment ID | 1,728.999 / 3,700.477 | 92,849.084 / 180,753.677 | — | 1 |
| 200M | Rare processor timeout | 1,532.085 / 1,950.838 | 2,071.088 / 2,245.610 | — | 47,620 |
| 200M | Common phrase, day + product | 3,692.596 / 4,279.182 | 3,834.121 / 4,028.586 | — | 4,713,814 |

| Rows | Parquet files | Parquet bytes | Companion bytes | Splits | Index build wall time (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| [2M](scale-benchmark-emr-2m.json) | 8 | 31,069,745 | 81,754,362 | 1 | 32,009.138 |
| [20M](scale-benchmark-emr-20m.json) | 20 | 308,789,575 | 883,289,197 | 5 | 82,841.468 |
| [200M](scale-benchmark-emr-200m.json) | 200 | 3,244,265,351 | 9,082,960,730 | 49 | 477,473.762 |

**No median-latency crossover through 200M.** Spark won all nine comparisons at p50. The sole IndexTables p95 win was the 200M common-phrase query (about 5.9% lower p95, but 3.8% higher p50). This result applies to the measured workload, not to all IndexTables or Spark workloads. The payment-ID scan returned one row; the IndexTables plan metrics do not report how many splits were opened. YARN recorded executor exits with code 137 during the 200M application; the failure cause and its latency contribution were not established by this run.

The EMR step completed at 02:36:28 UTC on 10 December 2026. AWS confirmed cluster `j-02958163JRMRS1KF27HJ` was `TERMINATED` at 02:37:53 UTC (`ALL_STEPS_COMPLETED`). Its creation-to-termination duration was about 69 minutes (1.15 hours); approximate cost was **$1.45** at public on-demand rates ($1.20/hour for EC2 plus EMR, about $0.064/hour for EBS and public IPv4), excluding S3 requests and storage. The 30-minute idle auto-termination policy was a backstop; the cluster shut down after the step.

## Snowflake estimate, not a benchmark

At an illustrative **$23 per decimal TB-month**, assuming Snowflake's compressed table takes the same space as the compressed S3 files and its search access path takes as much space again, 2M events would cost about **$0.00143/month** in storage, half table and half search access path. Search optimization build and maintenance also consume serverless credits. As an illustrative sensitivity, at $3/credit, 0.1 credit per month adds $0.30/month and 1 credit adds $3/month; no credit estimate was measured and this excludes warehouse query compute. Actual compression, access-path size, ingestion churn and prices vary. No raw events were loaded into Snowflake.

With the same assumptions, storage is about **$0.01420/month** at 20M (measured bytes), or **$0.142/month** at 200M (10× the 20M bytes, not measured).
