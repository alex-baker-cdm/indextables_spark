# Wide-event EMR benchmark

The fixture has 55 million synthetic payment events in 400 Zstandard
Parquet files, totaling **23,011,251,916 bytes** (418 compressed bytes per
row including all columns, versus about 16 compressed bytes per row in
the original 200M fixture). Each message contains the unique event ID,
a merchant-like value, and 12 deterministic pseudorandom tokens. A
420,001-row fixture check measured 420,001 distinct messages and a minimum
message length of 613 characters. One in 100,003 rows has the timeout
phrase; the timed rare-phrase query matched 550 rows. The exact-ID query
uses a permuted numeric `payment_id`. EMR 7.6.0 ran Spark 3.5.3 on YARN with one `m5d.xlarge`
primary and four `r5d.2xlarge` core nodes. Both engines queried the same
files. The benchmark used the released IndexTables 0.5.5 JAR and Arrow
aggregate reads (JAR SHA-256
`71f8bff0267c811641c8893433b52693f448774bad36f278260593060769dec2`).

Schema (Spark):

```text
event_id BIGINT, ts TIMESTAMP, product STRING, service STRING,
customer_id BIGINT, payment_id BIGINT, status STRING, error_code STRING,
message STRING, payload STRING, latency_ms BIGINT
```

Both companions use `INDEXING MODES ('message':'text')` and
`TARGET INPUT SIZE 2G`, without merging. IDs are numeric BIGINTs,
product is a string, and payload LIKE is a residual filter.

| Fast-fields mode | Build wall (s) | Split bytes | Splits | Min–max split size (MB) |
|---|---:|---:|---:|---:|
| HYBRID | 198.205 | 3,078,134,812 | 11 | 276.8–285.0 |
| DISABLED | 225.625 | 3,720,461,076 | 11 | 334.2–344.7 |

## Measurement protocol

Each cold pair used a fresh Spark application and a fresh explicit L2
path on NVMe at `/mnt/tmp`, confirmed in executor logs. Warm used one
application per mode and alternated engine order, starting with IndexTables
at repeat 0 (three IndexTables-first and two Spark-first pairs per query).
Spark and IndexTables matched on every timed positive result. The
tables show wall-clock p50 and nearest-rank p95 (the maximum with five
samples); S3 and executor CPU columns show the median per-query totals.
S3 bytes combine Hadoop S3A and native object-storage counters, not
cache hits or uninstrumented paths. CPU is successful Spark task-thread
CPU summed over the cluster, excluding native background threads.

## Cold, explicit NVMe cache

**Cold run-order caveat:** In every fresh Spark application, IndexTables
ran first and Spark Parquet ran second. Shared JVM or executor warm-up could
therefore favor Spark. Spark's median text-query S3 reads were nearly
unchanged between cold and warm (within 0.06% in both modes), so the
measurements do not show a material reduction in S3 reads from OS page
caching for those queries. Neither instrumented S3 bytes nor task CPU was
isolated from order effects; the direction and size of the net bias are
unknown.

**HYBRID**

| Query | Pairs | Spark p50 / p95 (s) | HYBRID p50 / p95 (s) | Spark S3 (MB) | HYBRID S3 (MB) | Spark CPU (s) | HYBRID CPU (s) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Rare timeout | 5 | 16.851 / 17.364 | 8.031 / 11.340 | 22,586.342 | 55.195 | 120.431 | 3.150 |
| Scoped common phrase | 5 | 14.802 / 14.997 | 8.660 / 9.840 | 22,871.097 | 263.479 | 74.284 | 5.604 |
| Full payment row | 5 | 6.719 / 7.077 | 2.760 / 3.335 | 5,821.534 | 3.638 | 20.363 | 2.692 |
| Payment checksum | 5 | 3.107 / 3.466 | 21.277 / 21.976 | 49.560 | 1,189.825 | 3.291 | 176.951 |
| Payment SUM only | 5 | 2.920 / 3.320 | 3.394 / 3.524 | 49.560 | 3.108 | 3.248 | 3.222 |

**DISABLED**

| Query | Pairs | Spark p50 / p95 (s) | DISABLED p50 / p95 (s) | Spark S3 (MB) | DISABLED S3 (MB) | Spark CPU (s) | DISABLED CPU (s) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Rare timeout | 5 | 16.939 / 17.627 | 8.466 / 8.545 | 22,586.342 | 55.198 | 123.024 | 3.323 |
| Scoped common phrase | 5 | 14.800 / 15.169 | 8.813 / 9.137 | 22,871.097 | 263.481 | 74.723 | 5.407 |
| Full payment row | 5 | 6.710 / 7.383 | 2.594 / 2.717 | 5,821.534 | 3.625 | 20.231 | 2.584 |
| Payment checksum | 5 | 3.024 / 3.126 | 3.520 / 4.241 | 49.560 | 5.877 | 3.213 | 3.300 |
| Payment SUM only | 5 | 2.982 / 3.344 | 3.413 / 3.450 | 49.560 | 3.101 | 3.338 | 3.105 |

## Warm, explicit NVMe cache

IndexTables kept the explicit NVMe L2 path in both warm applications.
For Spark, warm means repeated unindexed Parquet scans in an already
running application. The harness did not persist or cache the Spark
DataFrame, and the text scans still read approximately the same S3
bytes as cold. The experiment did not isolate JVM/JIT, metadata,
filesystem or other sources of the lower warm Spark latency.

HYBRID's `PREWARM INDEXTABLES CACHE ... FOR SEGMENTS (TERM_DICT, POSTINGS,
FAST_FIELD)` did not return before cancellation. The step started seven
prewarm tasks on four hosts and was cancelled after seven minutes
(`s-09939861T6HESAKNG9JG`); no timed queries ran in that step. The HYBRID
measurements below used one untimed pair per query, then five interleaved
timed pairs instead. The logs establish the point where the step stopped
making progress, not why.

DISABLED's PREWARM completed successfully for all 11 splits across four
hosts. Its slowest samples were the first timed rare (6.494 s) and
scoped-common (4.742 s) queries; they still read 49.6 MB and 32.7 MB
from S3 respectively. Later repeats brought the median instrumented S3
read to zero. Why those first queries still read S3 after PREWARM, and
how much of their elapsed time those reads explain, is unknown.
The two modes did not use equivalent warming
procedures; compare each with its paired Spark result, not with the other
mode's warm tail.

**HYBRID: warmed by query repeats**

| Query | Pairs | Spark p50 / p95 (s) | HYBRID p50 / p95 (s) | Spark S3 (MB) | HYBRID S3 (MB) | Spark CPU (s) | HYBRID CPU (s) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Rare timeout | 5 | 14.255 / 14.953 | 0.394 / 0.606 | 22,578.281 | 0.000 | 116.319 | 0.169 |
| Scoped common phrase | 5 | 11.233 / 11.414 | 0.727 / 0.935 | 22,859.038 | 0.000 | 64.665 | 1.467 |
| Full payment row | 5 | 4.237 / 4.267 | 0.145 / 0.271 | 5,808.623 | 0.000 | 15.066 | 0.068 |
| Payment checksum | 5 | 0.591 / 0.873 | 0.376 / 0.416 | 36.584 | 0.000 | 0.749 | 0.107 |
| Payment SUM only | 5 | 0.532 / 0.595 | 0.360 / 0.579 | 36.453 | 0.000 | 0.720 | 0.077 |

**DISABLED: warmed by PREWARM**

| Query | Pairs | Spark p50 / p95 (s) | DISABLED p50 / p95 (s) | Spark S3 (MB) | DISABLED S3 (MB) | Spark CPU (s) | DISABLED CPU (s) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Rare timeout | 5 | 14.271 / 17.212 | 0.460 / 6.494 | 22,579.723 | 0.000 | 114.733 | 0.178 |
| Scoped common phrase | 5 | 11.217 / 11.706 | 0.713 / 4.742 | 22,859.562 | 0.000 | 66.043 | 1.488 |
| Full payment row | 5 | 4.293 / 4.740 | 0.156 / 0.402 | 5,809.016 | 0.000 | 15.511 | 0.073 |
| Payment checksum | 5 | 0.570 / 0.790 | 0.398 / 0.660 | 36.584 | 0.000 | 0.777 | 0.097 |
| Payment SUM only | 5 | 0.552 / 0.620 | 0.363 / 0.493 | 36.453 | 0.000 | 0.734 | 0.077 |

The separate zero-match probe returned `COUNT(*) = NULL` in both
released companion modes and 0 in Spark. [PR #9](https://github.com/alex-baker-cdm/indextables_spark/pull/9)
fixes the Scala bug; it was not used in the timed runs.

See [raw measurements](scale-benchmark-emr-wide.json). The earlier narrow
fixture and results are unchanged.

## What changed the checksum

The result JSON includes a snapshot delta for each of the four executor
JVMs and the driver on every query. The original HYBRID cold sample's
helper cleared native measurements by calling `FfiProfiler.enable()`
before each snapshot; a local reproduction confirmed re-enabling clears
the existing sections. The four following cold trials and all warm trials
used a helper that only enables the profiler if it is inactive.

The table sums executor counters across the available checksum samples.
These cumulative section times overlap across sections and executors;
they are neither query wall time nor executor CPU. A dash means the
native map did not emit that key, not a measured zero.

| Mode and cache state | Profiled pairs | Merge columnars (calls / s) | Ensure fast fields (calls / s) | Leaf search (calls / s) | L2 hits / misses |
|---|---:|---:|---:|---:|---:|
| HYBRID cold | 4 | 88 / 677.586 | 220 / 748.531 | 220 / 7.063 | — / 88 |
| HYBRID repeated | 5 | 0 / 0.000 | 275 / 0.027 | 275 / 0.092 | 110 / 0 |
| DISABLED cold | 5 | — | 275 / 0.000031 | 275 / 16.978 | — / — |
| DISABLED prewarmed | 5 | — | 275 / 0.000029 | 275 / 0.396 | — / — |

HYBRID spent most of its cumulative checksum time preparing and merging
fast fields on cold misses. The repeated HYBRID checksum recorded L2
hits and no merges, cutting p50 from 21.277 s to 0.376 s. DISABLED did
not emit merge counters; its cold p50 was 3.520 s, close to but still
slower than its paired 3.024 s Spark scan, using 5.877 MB instead of
49.560 MB. The DISABLED index was about 21% larger than HYBRID's.

**Crossover:** At 23.01 GB of high-cardinality text, both modes beat
Spark on cold text filters and full-row retrieval, reading roughly
409×, 87× and 1,600× fewer S3 bytes respectively. The cold checksum and
SUM-only queries did not beat Spark on p50. Both modes beat their own
paired Spark baseline on warm p50 for all five shapes. This establishes
a benefit on these workloads at this scale, not a universal row-count
threshold.

## Larger fixture: 120M rows, 50.20 GB

The larger run began after the 55M cold and warm tables were complete.
It used the same 11-column generator, 860 Parquet files
(`50,199,492,679` bytes), and the same runner, cluster and cache policy.
The text needle remained rare. Both companions were built without merges.

| Fast-fields mode | Build wall (s) | Split bytes | Splits | Min–max split size (MB) |
|---|---:|---:|---:|---:|
| HYBRID | 335.208 | 6,738,079,842 | 24 | 274.0–282.2 |
| DISABLED | 454.962 | 8,139,079,929 | 24 | 330.1–342.3 |

This stage was stopped on the request to limit the walkthrough to stage 1.
HYBRID completed a single cold pair and five warm-repeat pairs per query.
DISABLED's step was cancelled after saving one cold pair per query; its
PREWARM step was cancelled before it ran. The [partial raw measurements](scale-benchmark-emr-wide-120000000.json)
contain the results, per-executor counters and build records. The single
cold pairs do not establish a p50 or p95, and the incomplete matrix is
not used for the crossover conclusion.

Two of the five 120M HYBRID warm checksum samples still had L2 misses
(four and six); they took 17.293 s and 17.621 s. The three with no
recorded misses took 0.402–0.439 s. The warm median therefore hides a
slow tail at the larger size. No default-cache or merged-split results
were collected.

## Teardown and cost

EMR cluster `j-003953525N2N3VKIT9HA` reached `TERMINATED` at
**9:08:49 pm PT on December 9, 2026** (05:08:49 UTC December 10), before
the 9:45 pm PT cutoff. AWS listed no active EMR clusters and no managed-policy
tags on the benchmark VPC, subnet or two managed security groups after
cleanup. Generated Parquet, companions and staged runner artifacts were
deleted; result JSON and logs were retained.

The run used **2.094 cluster-hours** and cost an estimated **$6.68**:
$3.163/hour for on-demand EC2 plus EMR in us-east-1, plus about $0.033/hour
for five 15 GiB gp3 root volumes and five public IPv4 addresses. The
estimate uses the EC2 launch time through EMR termination and excludes
S3 requests and storage. The failed initial launch provisioned no EC2
instances. Including the [earlier narrow run and diagnostic](scale-benchmark.md),
the total estimate is **$8.39** (about **3.45 cluster-hours**), excluding S3.
