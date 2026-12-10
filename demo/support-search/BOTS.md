# Devin roles in the support case demo

Omit `--local` to run real Devin sessions. In `--local` mode the same dashboard labels the partition workers as local; it does not claim those threads are Devin sessions.

| Role | Live Devin mode |
|---|---|
| Event-driven intake | A committed batch writes an S3 marker. The coordinator watches the landing prefix and claims the batch by ID, not by repeated UI clicks. |
| East and west bots | Concurrent Devin v1 API sessions each run `worker.py` on their own S3 input and output paths. They export Parquet, build a Spark/IndexTables shard, and return their indexed IDs and grouped counts. |
| Reference | The coordinator runs a separate query against DuckDB or Snowflake in parallel with the partitions. |
| Long-running coordinator | A Python process journals session IDs in SQLite, polls status, bounds the time/cost of each session, and resumes incomplete runs. It is not itself a Devin session. |
| Publication gate | The coordinator downloads the shards, re-queries them, and compares IDs and counts to the reference. Devin session output cannot bypass this gate. |

For the rehearsal, show the S3 arrival, open both session links, and then show the parity decision. If the API credential is unavailable, explicitly switch to `--local` and call it a fallback, not a live Devin run.
