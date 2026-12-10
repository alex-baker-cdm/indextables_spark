# How this maps to Devin bots

The web dashboard is a runnable local simulation of the roles below. Its workers are Python threads, **not live Devin sessions or linked automations**.

| Role | What runs in v1 | Devin equivalent |
|---|---|---|
| Event-driven intake | After the batch transaction commits, the coordinator sees its ID in the source table | A trusted batch-committed event starts a Devin Automation. Give it the batch ID and sandbox source, not secrets in the payload. |
| Export and index east / west | Two concurrent workers unload their region to Parquet and build a separate Spark/IndexTables shard | Two child sessions own separate task scopes and output prefixes. Both receive the same batch ID; neither writes the other shard. |
| Reference | A concurrent worker queries the source by phrase and region, returning IDs and grouped counts | A separate child session runs read-only SQL (Snowflake MCP once configured) and outputs results independently from the index workers. |
| Long-running coordinator | SQLite tracks queued/running/complete steps; resume scans incomplete batches | A durable session journals child session IDs and watches for completions, with a timeout and explicit escalation. Deliver each batch ID once or deduplicate replay. |
| Publication | A code-level gate compares IDs and counts, and requires the needle before updating the searchable pointer | Keep the publication rule deterministic; a Devin session reports the evidence but cannot bypass the gate. |

For a Capital One rehearsal, show the commit, the parallel workers, then the decision to publish. Avoid claiming that local worker execution is evidence of a real Devin Automation or that DuckDB is a connected Snowflake warehouse.
