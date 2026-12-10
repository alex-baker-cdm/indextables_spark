# Spark Parquet scan versus IndexTables

## Realistic EMR fixture: 55M rows, 23.01 GB

**At 23 GB of high-cardinality payment events, both IndexTables companion
modes beat plain Spark Parquet on cold text search and full-row retrieval
by payment ID. They did not beat Spark on cold checksum or SUM-only p50.**
The [wide-event report](scale-benchmark-emr-wide.md) has all four
five-pair tables, including p50/p95, instrumented S3 bytes, executor
CPU, build metrics and raw output.

The fixture has 400 Zstandard Parquet files, about 418 compressed bytes
per row, distinct event messages and shuffled numeric payment IDs.
EMR 7.6.0 used Spark 3.5.3 on YARN with one `m5d.xlarge` primary and
four `r5d.2xlarge` core nodes. Both modes used the released 0.5.5 JAR,
Arrow, `message:text`, `TARGET INPUT SIZE 2G`, no merge and an explicit
NVMe L2 path under `/mnt/tmp`. Each mode used five independent cold
applications per query and five paired warm samples in the same
application; all timed signatures matched.

**Cold run-order caveat:** In every fresh Spark application, IndexTables
ran first and Spark Parquet ran second. Shared JVM or executor warm-up could
therefore favor Spark. Spark's median text-query S3 reads were nearly
unchanged between cold and warm (within 0.06% in both modes), so the
measurements do not show a material reduction in S3 reads from OS page
caching for those queries. Neither instrumented S3 bytes nor task CPU was
isolated from order effects; the direction and size of the net bias are
unknown.

| Query | Cold Spark / HYBRID p50 (s) | Cold Spark / DISABLED p50 (s) | Warm Spark / HYBRID p50 (s) | Warm Spark / DISABLED p50 (s) |
|---|---:|---:|---:|---:|
| Rare timeout | 16.851 / 8.031 | 16.939 / 8.466 | 14.255 / 0.394 | 14.271 / 0.460 |
| Scoped common phrase | 14.802 / 8.660 | 14.800 / 8.813 | 11.233 / 0.727 | 11.217 / 0.713 |
| Full payment row | 6.719 / 2.760 | 6.710 / 2.594 | 4.237 / 0.145 | 4.293 / 0.156 |
| Payment checksum aggregate | 3.107 / 21.277 | 3.024 / 3.520 | 0.591 / 0.376 | 0.570 / 0.398 |
| Payment SUM only | 2.920 / 3.394 | 2.982 / 3.413 | 0.532 / 0.360 | 0.552 / 0.363 |

Warm Spark means repeated plain scans in one application, with no
explicit Spark data caching; the relative contributions of JVM/JIT,
metadata, filesystem or other effects were not measured. DISABLED
completed PREWARM on all 11 splits; HYBRID's PREWARM did not return, so
the HYBRID warm table excludes one untimed query pair per shape instead.
The four profiled HYBRID cold checksums recorded 88 L2 misses; the five
warm checksums recorded 110 hits and zero misses. DISABLED did not emit
hit/miss keys. Its 6.494 s rare and 4.742 s scoped-common p95s were the
first timed samples, which still fetched 49.6 MB and 32.7 MB from S3.
Why those reads remained after PREWARM, and how much latency they
contributed, is unknown.

## Earlier narrow fixture: local Spark

Both paths query the same synthetic S3 Parquet using Spark 3.5.3 and the IndexTables 0.5.5 companion. We alternate engine order and measure 30 warm-session samples per route and query after a parity/warm-up execution. Each query returns the same count, sum, minimum and maximum of event IDs; this is a bounded correctness check, not exact set equality. Nearest-rank p95 uses the 29th ordered observation. These are local Spark measurements, not a Spark cluster or a concurrency test.

| Rows | Query | Spark Parquet p50 / p95 (ms) | IndexTables p50 / p95 (ms) | Matches |
| ---: | --- | ---: | ---: | ---: |
| 2,000,000 | Payment checksum aggregate | 1,968.579 / 2,500.123 | 577.580 / 650.552 | 1 |
| 2,000,000 | Rare processor timeout | 2,926.181 / 3,721.780 | 440.345 / 510.338 | 480 |
| 2,000,000 | Common phrase, day + product | 3,286.904 / 3,772.703 | 511.202 / 691.937 | 47,134 |
| 20,000,000 | Payment checksum aggregate | 7,004.409 / 9,960.467 | 543.057 / 780.958 | 1 |
| 20,000,000 | Rare processor timeout | 7,336.495 / 8,346.592 | 431.827 / 586.269 | 4,780 |
| 20,000,000 | Common phrase, day + product | 10,696.522 / 17,810.407 | 770.781 / 1,166.396 | 471,364 |

At 2M, IndexTables is already faster across these three queries on this machine. The smallest tested size is **not** a measured crossover; comparing with a co-located Spark cluster, changing storage layout or selectivity, or using smaller files can change the result. The 2M run shared the machine with other demo work.

The [2M raw results](scale-benchmark-2m.json) reused the original eight-file fixture: **31,069,745 bytes of Parquet**, **81,754,852 bytes of companion data**, and **25,158 ms** reported by the earlier Spark companion build (1 split). Spark reported 8 selected files and 31,069,745 bytes of file lengths for all Parquet scans, not actual transferred bytes. IndexTables exposed output-row count but not comparable file or byte counters on the scan node.

The [20M raw results](scale-benchmark-20m.json) used **308,789,906 bytes of Parquet** across 20 files and **883,422,305 bytes of companion data**. The earlier build reported **94,380 ms** for five splits. The unpartitioned Parquet path selected all 20 files for all three queries; the selected file lengths do not represent transferred bytes. IndexTables median latency was 13–17× lower than the unindexed scan at 20M on this fixture. The 200M run was assigned to the separate EMR benchmark and was not attempted locally.

## Earlier narrow fixture: AWS EMR

EMR 7.6.0 in `us-east-1` ran Spark 3.5.3 on YARN with IndexTables 0.5.5, one on-demand `m5.xlarge` primary and two on-demand `m5.2xlarge` core nodes. For each scale, both routes read the same synthetic S3 Parquet files in the same Spark session. The parity and warm-up pass and each timed pair matched on count, sum, minimum and maximum of event IDs. The 2M and 20M measurements use five samples per route (p95 is the maximum); 200M uses 20 samples per route (nearest-rank p95 is the 19th of 20). Local medians are context, not normalized cluster comparisons.

| Rows | Query | EMR Spark Parquet p50 / p95 (ms) | EMR IndexTables p50 / p95 (ms) | Local p50 Spark / IndexTables (ms) | Matches |
| ---: | --- | ---: | ---: | ---: | ---: |
| 2M | Payment checksum aggregate | 394.885 / 639.873 | 7,227.705 / 8,023.531 | 1,968.579 / 577.580 | 1 |
| 2M | Rare processor timeout | 344.522 / 430.939 | 886.904 / 981.924 | 2,926.181 / 440.345 | 480 |
| 2M | Common phrase, day + product | 393.689 / 415.357 | 941.948 / 995.588 | 3,286.904 / 511.202 | 47,134 |
| 20M | Payment checksum aggregate | 766.936 / 914.467 | 14,169.997 / 15,837.625 | 7,004.409 / 543.057 | 1 |
| 20M | Rare processor timeout | 574.270 / 696.148 | 881.863 / 1,027.907 | 7,336.495 / 431.827 | 4,780 |
| 20M | Common phrase, day + product | 846.547 / 919.735 | 924.093 / 1,124.977 | 10,696.522 / 770.781 | 471,364 |
| 200M | Payment checksum aggregate | 1,728.999 / 3,700.477 | 92,849.084 / 180,753.677 | — | 1 |
| 200M | Rare processor timeout | 1,532.085 / 1,950.838 | 2,071.088 / 2,245.610 | — | 47,620 |
| 200M | Common phrase, day + product | 3,692.596 / 4,279.182 | 3,834.121 / 4,028.586 | — | 4,713,814 |

| Rows | Parquet files | Parquet bytes | Companion bytes | Splits | Index build wall time (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| [2M](scale-benchmark-emr-2m.json) | 8 | 31,069,745 | 81,754,362 | 1 | 32,009.138 |
| [20M](scale-benchmark-emr-20m.json) | 20 | 308,789,575 | 883,289,197 | 5 | 82,841.468 |
| [200M](scale-benchmark-emr-200m.json) | 200 | 3,244,265,351 | 9,082,960,730 | 49 | 477,473.762 |

**No median-latency crossover through 200M on this narrow fixture.**
Spark won all nine comparisons at p50. The sole IndexTables p95 win
was the 200M common-phrase query (about 5.9% lower p95, but 3.8% higher
p50). Row count overstated the scan workload: 200M rows compressed
to 3.24 GB, about 16 bytes per row, and `message` had only four distinct
values, a dictionary-friendly workload rather than a scan over distinct
event text. The cluster had no NVMe instance storage, the harness did
not specify a YARN L2 path, and no explicit PREWARM ran. L2 activation
was not verified. The payment query was a four-aggregate checksum over
one match, not a full-row lookup. YARN recorded executor exits with code
137 during the 200M application; the cause and latency impact were not
established.

The EMR step completed at 02:36:28 UTC on 10 December 2026. AWS confirmed cluster `j-02958163JRMRS1KF27HJ` was `TERMINATED` at 02:37:53 UTC (`ALL_STEPS_COMPLETED`). Its creation-to-termination duration was about 69 minutes (1.15 hours); approximate cost was **$1.45** at public on-demand rates ($1.20/hour for EC2 plus EMR, about $0.064/hour for EBS and public IPv4), excluding S3 requests and storage. The 30-minute idle auto-termination policy was a backstop; the cluster shut down after the step.

### Exact-ID investigation

The 200M companion split schema records `payment_id` as `i64` with `indexed=true`, `fast=true`, and `stored=false`. It is an indexed numeric field, not tokenized text, an exact string, or an unindexed projection from Parquet. The build overrides only `message` to tokenized text. IndexTables' [`exact_only` guidance](../../../docs/reference/features.md#compact-string-indexing-companion-splits) is for **strings** such as UUIDs; changing the numeric fixture to use hashed strings would not fix a missing index and would change what we measured.

On a second EMR cluster with the same shape, the unchanged equality query took **117.855, 88.136 and 93.008 seconds**; driver plan construction took **2.158, 0.323 and 0.283 seconds** respectively. All three results matched `[1, 265, 265, 265]` ([plans and raw timings](scale-benchmark-emr-lookup.json)). The driver logged `PUSHED: EqualTo(payment_id,265)` with zero unsupported filters, and the final plan shows `IndexTables4SparkSimpleAggregateScan` pushing the four aggregates. The driver planned **all 49 of 49 splits** on each run (13, 25 and 49 Spark tasks, respectively), with no split pruned. The columnar aggregate readers open these splits and execute native Arrow FFI aggregates against fast fields. They do not use the companion's Parquet row retrieval reader for this query. The scan stages took 115.018, 87.513 and 92.323 seconds; most of the wall time was in the executor stage, not planning or Spark's final reduction. Using the null-safe equality operator `<=>` did not avoid the same aggregate path or improve latency (93.052 s, identical signature).

In the first probe, executor profiler samples accumulated **408.562 s** in `agg_ensure_fast_fields`, **386.268 s** in `pc_merge_columnars`, **19.279 s** in `pc_native_fast_read`, and just **3.107 s** in `agg_leaf_search` (32 calls each). These are overlapping, parallel execution counters, not additive wall times. The measured bottleneck in that sample is preparing fast-field columns for aggregate execution across the splits, not finding the term or fetching a matching row from Parquet. The profiler did not isolate elapsed S3 download time from other work in those sections. The next two runs reproduced the wall time but collected only driver-side counters. The profiler fans out by **host**, not every executor JVM, and the first enable reached one host while YARN was still adding executors; none of the three cache snapshots reported hit or miss counters. Counter resets do not flush caches. This does not show that each query was cache-cold or establish how much an explicit L2 path would save.

The Spark generator creates IDs from a sequence but redistributes rows with `repartition` before writing; it does not range-partition or sort by payment ID. The 200 Parquet footers each contain one 1M-row group. Min/max statistics allow 97 groups to contain `265`, exactly matching the 97M rows the measured Spark scan emitted before the equality filter. Spark still selected all 200 files; the selected file lengths are not transferred bytes. A separate existing ID, `100000000`, is inside the min/max range of all 200 groups, and the Spark scan emitted 200M rows. In the diagnostic run, the three samples for `265` were **4.512, 1.760 and 1.498 s**, and for `100000000` **2.382, 2.308 and 2.213 s** (fixed order; the first scan warmed Spark and storage, so this is not a controlled latency ratio). The original lookup benefits from being near the low end of the ID range, not from a sorted layout that isolates the match to a single file. Uniformly scattered IDs can similarly leave every row group eligible. The main comparison still uses the original query and file layout.

The companion is **2.80×** the compressed source size. It does not store copies of the raw text rows, but the build indexes all columns by default and `HYBRID` also stores native fast fields. In one extracted 4M-row companion split, 91,781,585 bytes were fast fields, 54,673,282 postings, 18,546,479 term dictionaries, 16,096,000 document-store data, and 723,635 positions. The split has 19 schema entries, 13 fast, including internal fields. A separate local size-only check built the same eight 2M input files with the release's native builder: `HYBRID` produced 81,746,582 bytes and `PARQUET_ONLY` produced 38,642,235 bytes, both with 2M indexed documents. This isolates a substantial storage cost of `HYBRID`; it is not an EMR query result or evidence that switching modes fixes lookup latency.

The baseline's `TARGET INPUT SIZE 64M` trades smaller build tasks for 49 searchable splits, considerably below the documented 2GB default input grouping. No `MERGE SPLITS` was run. For a read-heavy deployment, [larger input groups or merge](../../../docs/reference/sql-commands.md#merge-splits) are worth measuring against build memory and search parallelism, and [selective indexing](../../../docs/reference/sql-commands.md#build-companion) can avoid indexing unused columns. `HYBRID` lets this query use native fast fields for the checksum, so `PARQUET_ONLY` is a size/aggregation tradeoff, not a like-for-like query-path fix. The harness requests the [L2 disk cache](../../../docs/reference/configuration.md#l2-disk-cache) but only sets an explicit path for local Spark. On YARN the released code needs a discoverable writable `/local_disk0` or an explicit path; the enable flag alone does not create one.

**Finding for the maintainer:** The measured bottleneck is in the release's pushed aggregate path, not missing ID indexing or missing predicate pushdown. The useful next comparison is to run the same SQL and signature with and without Arrow FFI aggregate reads on the same index, with profiler counters enabled and collected on every active executor JVM, and to isolate whether native fast-field preparation can be deferred until after term matching. This finding is **Sev 2**: an exact-match aggregate is substantially degraded in this benchmark, with a working plain Spark fallback and no correctness failure observed for the lookup. No build or cache setting was shown to fix the dominant cost, so we did not substitute new settings or publish an optimized benchmark.

The diagnostic step `s-0876391DD70GATXLCZU` completed, and AWS confirmed diagnostic cluster `j-07154231XFIKM1MEKZSL` was `TERMINATED` at **02:53:14 UTC**. It ran for about **12.5 minutes (0.208 cluster-hours)** and cost approximately **$0.26**, giving about **1.36 cluster-hours / $1.71** across both runs under the same pricing assumptions. The managed-policy tag was removed from the VPC, subnet and both managed security groups. Diagnostic logs were retained as evidence.

After reproducing the baseline build, rerun the probe with the same release JAR and cluster environment: `spark-submit --master yarn --deploy-mode client --jars "$jar" profile_emr_lookup.py --source "$base/200000000" --work "$work" --output "$base/results/profile-lookup.json"`. The benchmark's generated data and indexes were deleted after the investigation; the raw timings and S3 logs were retained.

## Snowflake estimate, not a benchmark

At an illustrative **$23 per decimal TB-month**, assuming Snowflake's compressed table takes the same space as the compressed S3 files and its search access path takes as much space again, 2M events would cost about **$0.00143/month** in storage, half table and half search access path. Search optimization build and maintenance also consume serverless credits. As an illustrative sensitivity, at $3/credit, 0.1 credit per month adds $0.30/month and 1 credit adds $3/month; no credit estimate was measured and this excludes warehouse query compute. Actual compression, access-path size, ingestion churn and prices vary. No raw events were loaded into Snowflake.

With the same assumptions, storage is about **$0.01420/month** at 20M (measured bytes), or **$0.142/month** at 200M (10× the 20M bytes, not measured).
