# Wide-event EMR benchmark (interim)

The fixture has 55 million synthetic payment events in 400 Zstandard
Parquet files, totaling **23,011,251,916 bytes** (418 compressed bytes per
row including all columns). Messages contain the event ID and distinct
synthetic diagnostic text; the exact-ID query uses a permuted numeric
`payment_id`. EMR 7.6.0 ran Spark 3.5.3 on YARN with one `m5d.xlarge`
primary and four `r5d.2xlarge` core nodes. Both engines queried the same
files. The benchmark used the released IndexTables 0.5.5 JAR and Arrow
aggregate reads.

Both companions use `INDEXING MODES ('message':'text')` and
`TARGET INPUT SIZE 2G`, without merging. IDs are numeric BIGINTs,
product is a string, and payload LIKE is a residual filter.

| Fast-fields mode | Build wall (s) | Split bytes | Splits | Min–max split size (MB) |
|---|---:|---:|---:|---:|
| HYBRID | 198.205 | 3,078,134,812 | 11 | 276.8–285.0 |
| DISABLED | 225.625 | 3,720,461,076 | 11 | 334.2–344.7 |

## Cold, explicit NVMe cache

One sample per query, each in a fresh Spark application and with a fresh
explicit L2 path. Spark and IndexTables matched on every timed result.
One sample does not estimate a latency distribution. Bytes below combine
Hadoop S3A read and native object-storage counters; they exclude local
cache hits and any uninstrumented reads. CPU is successful Spark task
thread CPU and does not include native background threads.

| Query | Spark wall (s) | HYBRID wall (s) | Spark S3 bytes | HYBRID S3 bytes | Spark CPU (s) | HYBRID CPU (s) |
|---|---:|---:|---:|---:|---:|---:|
| Rare timeout | 17.364 | 10.729 | 22,586,341,750 | 55,193,018 | 121.904 | 3.236 |
| Scoped common phrase | 14.944 | 9.840 | 22,871,096,741 | 263,479,975 | 73.951 | 5.718 |
| Full payment row | 7.077 | 3.335 | 5,821,533,828 | 3,638,346 | 20.363 | 2.692 |
| Payment checksum | 3.466 | 21.787 | 49,559,910 | 1,189,825,362 | 3.165 | 178.709 |
| Payment SUM only | 3.320 | 3.473 | 49,559,910 | 3,108,166 | 3.130 | 3.222 |

Executor logs confirm that IndexTables enabled L2 under `/mnt/tmp`, which
EMR mounted on local NVMe. The collected cold snapshots covered all four
executors but did not return native profiler section timings or cache hit/miss
counters; enablement does not prove a hit. The PREWARM and DISABLED timings
are pending. The zero-match checksum is tracked separately: the release
can return NULL for COUNT(*) where Spark returns 0; see
[PR #9](https://github.com/alex-baker-cdm/indextables_spark/pull/9).

See [raw measurements](scale-benchmark-emr-wide.json). The earlier narrow
fixture and results are unchanged.
