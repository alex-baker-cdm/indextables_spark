# Support case search demo

A batch of synthetic support cases lands in a source table. A long-running coordinator notices the commit, fans out one reference worker and two regional export/index workers, then publishes only if case IDs and grouped counts agree. No customer data or AI keys are needed.

## Run locally

Requirements: Python 3.10+, Java 17 and a Linux x86-64 machine for the JAR below. Use a single server process. From `demo/support-search`:

```sh
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
curl -fLo indextables.jar https://repo1.maven.org/maven2/io/indextables/indextables_spark/0.5.5_spark_3.5.3/indextables_spark-0.5.5_spark_3.5.3-linux-x86_64-shaded.jar
python app.py --jar indextables.jar
```

Open [http://127.0.0.1:8625](http://127.0.0.1:8625). The default is **DuckDB · local reference**. Drop a batch with seed 42, wait for **published**, inspect the parity table, and search for **delayed shipment**. The first batch also starts Spark, so expect a longer first run. The `-needle` case is guaranteed; the rest of the descriptions are repeatable by seed. Search covers both regions of the latest published batch. Parity compares phrase matches in the east region on both engines, checks the exact IDs, compares grouped counts, and requires the needle.

```sh
python -m unittest discover -s . -p 'test_*.py'
curl -fsS http://127.0.0.1:8625/api/runs
```

The demo is intended for a trusted local session and binds to loopback. `--port` changes the port; `--root` sets the data directory. Otherwise, DuckDB and Snowflake use separate `.local/` roots. SQLite records run/step state; restarting with the same root replays incomplete runs and does not requeue terminal batches. Use a fresh root for a clean rehearsal. There is no shared-state worker deployment or automatic retry of terminal runs in v1.

## Switch to Snowflake

After a trial/sandbox warehouse is ready, set these environment variables through your secret manager—never in this repo:

- `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_WAREHOUSE`
- `SNOWFLAKE_PRIVATE_KEY` (PEM contents, escaped-newline PEM, or a local file path), `SNOWFLAKE_PRIVATE_KEY_FILE_PWD` if encrypted
- `SNOWFLAKE_DATABASE` and `SNOWFLAKE_SCHEMA` pointing to a dedicated demo schema; optional `SNOWFLAKE_ROLE`

```sh
python app.py --source snowflake --jar indextables.jar
```

The role needs warehouse/database/schema usage and table creation/read/write in the dedicated schema. The demo creates `DEVIN_SUPPORT_CASE_DEMO`, and uses the connecting user's private internal stage (`@~/devin_support_demo/`) for Parquet unloads, then downloads to the local lakehouse. Use a dedicated sandbox user/schema; staged files and rows are left for inspection. Source commits are detected by polling committed batch IDs; this is not a Snowflake webhook. Only append complete synthetic batches; do not edit a previously seen batch.

The Snowflake adapter can be enabled without code changes, but its full data path was not verified on the suspended account. The default local path needs no AWS. V1 stores Parquet and IndexTables locally because no usable keyless AWS role was available in the demo session. Two Spark workers create separate standalone IndexTables shards from regional Parquet, not a shared companion table, to allow concurrent writes without competing over one transaction log. The layout is not intended to represent production scale or benchmark performance.

See [bot mapping](BOTS.md) for the next step from local workers to Devin.
