import json
import os
import re
import sys
import threading
import time
from pathlib import Path
from tempfile import TemporaryDirectory

import boto3
import duckdb


PHRASES = ("processor timeout", "retry queue", "gateway upgrade")
DEFAULT_SOURCE = "s3://devin-capone-support-search-438468714515/payment-events/v1"
PARITY_SCOPE = 'phrase "processor timeout", product card, ts in [2026-01-14, 2026-01-15), no LIMIT'
SUMMARY_COLUMNS = "event_day, product, service, attempted, failed, failure_rate, p95_latency_ms"
EXTENSION = "io.indextables.extensions.IndexTablesSparkExtensions"
PROVIDER = "io.indextables.spark.core.IndexTables4SparkTableProvider"
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "support-search"))
from sources import snowflake_connect


def parity_scope(source):
    dataset_label = "2M-row S3 fixture" if source == DEFAULT_SOURCE else source
    return f"{dataset_label}; {PARITY_SCOPE}"


def source_uri(value):
    if not re.fullmatch(r"s3://[a-z0-9][a-z0-9.-]+/[A-Za-z0-9_/-]+", value):
        raise ValueError("Use an S3 URI with a dedicated demo prefix.")
    return value.rstrip("/")


def credentials():
    key = os.getenv("AWS_DEVIN_ACCESS_KEY_ID")
    secret = os.getenv("AWS_DEVIN_SECRET_ACCESS_KEY")
    return boto3.Session(aws_access_key_id=key, aws_secret_access_key=secret,
                         region_name=os.getenv("AWS_REGION", "us-east-1"))


def dataset(uri):
    bucket, key = uri[5:].split("/", 1)
    return bucket, key


def seed(uri, rows, spark, timeout):
    bucket, key = dataset(uri)
    client = credentials().client("s3")
    if client.list_objects_v2(Bucket=bucket, Prefix=f"{key}/", MaxKeys=1).get("KeyCount"):
        raise ValueError("Dataset prefix is already used. Choose a new prefix rather than overwrite it.")
    events = spark.spark.sql(f"""
        WITH fixture AS (
          SELECT id, pmod(id, 14) AS day, pmod(id DIV 14, 3) AS prod,
                 pmod(id DIV 42, 2) AS svc, pmod(id DIV 84, 1000) AS sample
          FROM range({rows})
        ), trials AS (
          SELECT *,
                 CASE WHEN day = 13 AND prod = 0 AND svc = 0 AND sample < 20
                      THEN 350 ELSE 65 + pmod(id, 100) END AS latency_ms
          FROM fixture
        )
        SELECT id AS event_id,
               TIMESTAMP '2026-01-01 00:00:00' + make_interval(0,0,0,day,0,0,pmod(id,86400)) AS ts,
               element_at(array('card','bank','auto'), CAST(prod + 1 AS INT)) AS product,
               IF(svc = 0, 'payments', 'app') AS service,
               pmod(id, 80000) AS customer_id, IF(svc = 0, id, NULL) AS payment_id,
               CASE WHEN latency_ms > {timeout} OR (svc = 0 AND sample = 999)
                    THEN 'failed' ELSE 'ok' END AS status,
               CASE WHEN latency_ms > {timeout} THEN 'PROCESSOR_TIMEOUT'
                    WHEN svc = 0 AND sample = 999 THEN 'DECLINED' ELSE 'NONE' END AS error_code,
               CASE WHEN latency_ms > {timeout} THEN 'processor timeout after gateway config change'
                    WHEN pmod(id, 19993) = 0 THEN 'retry queue drained successfully'
                    WHEN pmod(id, 19991) = 0 THEN 'gateway upgrade completed successfully'
                    ELSE 'request complete' END AS message,
               to_json(named_struct('gateway', 'gateway-v3', 'timeout_ms', {timeout})) AS payload,
               latency_ms
        FROM trials
    """)
    events.repartition(max(8, (rows + 999_999) // 1_000_000)).write.option(
        "compression", "zstd").parquet(f"s3a://{uri[5:]}/data")
    files = sum(obj["Key"].endswith(".parquet")
                for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=f"{key}/data/")
                for obj in page.get("Contents", []))
    client.put_object(Bucket=bucket, Key=f"{key}/manifest.json",
                      Body=json.dumps({"rows": rows, "generator": 1, "files": files, "timeout_ms": timeout}))


def manifest(uri):
    bucket, key = dataset(uri)
    response = credentials().client("s3").get_object(Bucket=bucket, Key=f"{key}/manifest.json")
    with response["Body"] as body:
        return json.load(body)


class DuckEngine:
    def __init__(self, path, uri, threads):
        self.path = path
        self.conn = duckdb.connect(str(path))
        self.conn.execute(f"SET threads={threads}")
        self.extension("httpfs")
        session = credentials()
        values = session.get_credentials().get_frozen_credentials()
        def setting(name, value):
            self.conn.execute(f"SET {name} = ?", [value])
        setting("s3_region", session.region_name)
        setting("s3_access_key_id", values.access_key)
        setting("s3_secret_access_key", values.secret_key)
        if values.token:
            setting("s3_session_token", values.token)
        self.conn.execute(f"CREATE TEMP VIEW events AS SELECT * FROM read_parquet('{uri}/data/*.parquet')")

    def extension(self, name):
        root = os.getenv("DUCKDB_EXTENSION_DIR")
        if root:
            path = str(Path(root).resolve() / f"{name}.duckdb_extension").replace("'", "''")
            self.conn.execute(f"LOAD '{path}'")
        else:
            self.conn.execute(f"LOAD {name}")

    def prepare_fts(self):
        self.extension("fts")
        if self.conn.execute("SELECT count(*) FROM information_schema.schemata WHERE schema_name='fts_main_fts_source'").fetchone()[0]:
            return
        self.conn.execute("CREATE TABLE fts_source AS SELECT event_id, message FROM events")
        try:
            self.conn.execute("PRAGMA create_fts_index('fts_source', 'event_id', 'message', stemmer='none', stopwords='none')")
        finally:
            self.conn.execute("DROP TABLE fts_source")
        self.conn.execute("CHECKPOINT")

    def index_bytes(self):
        return self.path.stat().st_size

    def query(self, engine, kind, phrase):
        if engine == "optimized":
            # FTS conjunction is equivalent only on this deliberately controlled fixture.
            return self.conn.execute("""
                SELECT candidate_id FROM (SELECT name AS candidate_id FROM fts_main_fts_source.docs)
                WHERE fts_main_fts_source.match_bm25(candidate_id, ?, conjunctive := TRUE) IS NOT NULL
                ORDER BY candidate_id
            """, [phrase]).fetchall()
        return self.conn.execute("SELECT event_id FROM events WHERE message LIKE ? ORDER BY event_id",
                                 [f"%{phrase}%"]).fetchall()

    def reference_summary(self):
        return self.conn.execute("""
            SELECT strftime(ts, '%Y-%m-%d') AS event_day, product, service,
                   count(payment_id), count(*) FILTER (WHERE payment_id IS NOT NULL AND status='failed'),
                   round(count(*) FILTER (WHERE payment_id IS NOT NULL AND status='failed') /
                         greatest(count(payment_id), 1), 6),
                   round(quantile_cont(latency_ms, 0.95), 3)
            FROM events GROUP BY 1,2,3 ORDER BY 1,2,3
        """).fetchall()

    def scoped_reference(self):
        return self.conn.execute("""
            SELECT event_id FROM events
            WHERE product = 'card' AND CAST(ts AS DATE) = DATE '2026-01-14'
              AND message LIKE '%processor timeout%' ORDER BY event_id
        """).fetchall()

    def close(self):
        self.conn.close()


class DuckSummaries:
    mode = "DuckDB (Snowflake stand-in)"

    def __init__(self, storage, threads):
        self.conn = duckdb.connect()
        self.conn.execute(f"SET threads={threads}")
        self.conn.execute("CREATE TABLE daily_summary AS SELECT * FROM read_parquet(?)", [str(storage)])

    def summary(self):
        return self.conn.execute(f"SELECT {SUMMARY_COLUMNS} FROM daily_summary ORDER BY 1,2,3").fetchall()

    def close(self):
        self.conn.close()


class SnowEngine:
    mode = "Snowflake"
    idle_check_seconds = 300

    def __init__(self, result_cache=False):
        self.table = self.table_name("SNOWFLAKE_SUMMARY_TABLE")
        self.result_cache = result_cache
        self.lock = threading.RLock()
        self.connect()

    def connect(self):
        try:
            database, schema, _ = self.table.split(".")
            self.conn = snowflake_connect(database=database, schema=schema,
                                          role=os.getenv("SNOWFLAKE_ROLE", "DEMO_LOADER"))
            self.run(f"ALTER SESSION SET USE_CACHED_RESULT = {'TRUE' if self.result_cache else 'FALSE'}")
        except Exception as exc:
            self.raise_snow(exc)

    def healthy(self):
        if self.conn.is_closed():
            return False
        if time.monotonic() - self.used < self.idle_check_seconds:
            return True
        try:
            self.run("SELECT 1")
            return True
        except Exception:
            return False

    def run(self, sql, params=()):
        with self.conn.cursor() as cursor:
            rows = cursor.execute(sql, params).fetchall()
        self.used = time.monotonic()
        return rows

    @staticmethod
    def raise_snow(exc):
        if getattr(exc, "errno", None) == 666:
            raise RuntimeError("Snowflake account suspended (000666). Use the labelled DuckDB stand-in.") from None
        raise exc

    @staticmethod
    def table_name(setting):
        value = os.getenv(setting, "").upper()
        if not re.fullmatch(r"[A-Z_][A-Z0-9_]*(?:\.[A-Z_][A-Z0-9_]*){2}", value):
            raise ValueError(f"Set {setting} to <database>.<demo_schema>.<table>.")
        return value

    def execute(self, sql, params=()):
        with self.lock:
            if not self.healthy():
                self.reconnect()
            try:
                return self.run(sql, params)
            except Exception as exc:
                self.used = float("-inf")
                if not sql.lstrip().upper().startswith("SELECT") or self.healthy():
                    self.raise_snow(exc)
            self.reconnect()
            return self.run(sql, params)

    def reconnect(self):
        try:
            self.conn.close()
        except Exception:
            pass
        self.connect()

    def executemany(self, sql, rows):
        with self.lock:
            if not self.healthy():
                self.reconnect()
            with self.conn.cursor() as cursor:
                cursor.executemany(sql, rows)
            self.used = time.monotonic()

    def summary(self):
        return self.execute(f"SELECT {SUMMARY_COLUMNS} FROM {self.table} ORDER BY 1,2,3")

    def publish(self, rows):
        self.execute(f"""CREATE TABLE IF NOT EXISTS {self.table} (
            event_day VARCHAR, product VARCHAR, service VARCHAR, attempted INTEGER, failed INTEGER,
            failure_rate DOUBLE, p95_latency_ms DOUBLE)""")
        with self.lock:
            try:
                with self.conn.cursor() as cursor:
                    cursor.execute("BEGIN")
                    cursor.execute(f"DELETE FROM {self.table}")
                    cursor.executemany(f"INSERT INTO {self.table} VALUES (?, ?, ?, ?, ?, ?, ?)", rows)
                    self.conn.commit()
            except Exception as exc:
                self.conn.rollback()
                self.raise_snow(exc)

    def close(self):
        self.conn.close()


class SparkEngine:
    def __init__(self, uri, jar, workspace, master="local[4]"):
        from pyspark.sql import SparkSession

        self.uri = uri
        self.prewarmed = set()
        self.query_plans = {}
        self.plan_versions = {}
        self.plan_client = None
        if master.startswith("local"):
            os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
        session = credentials()
        creds = session.get_credentials().get_frozen_credentials()
        jars = ",".join(filter(None, (str(jar) if jar else "", os.getenv("CASE_SEARCH_SPARK_EXTRA_JARS"))))
        builder = (SparkSession.builder.master(master).appName("Payment events")
                   .config("spark.sql.extensions", EXTENSION)
                   .config("spark.ui.enabled", "false")
                   .config("spark.sql.session.timeZone", "UTC")
                   .config("spark.sql.shuffle.partitions", "4")
                   .config("spark.indextables.cache.disk.enabled", "true")
                   .config("spark.indextables.aws.region", session.region_name)
                   .config("spark.indextables.aws.accessKey", creds.access_key)
                   .config("spark.indextables.aws.secretKey", creds.secret_key))
        if jars:
            builder = builder.config("spark.jars", jars)
        if master.startswith("local"):
            builder = builder.config("spark.indextables.cache.disk.path", str(workspace / "spark-cache"))
        builder = builder.config("spark.hadoop.fs.s3a.endpoint", f"s3.{session.region_name}.amazonaws.com")
        if session.get_credentials().method == "iam-role":
            builder = builder.config("spark.hadoop.fs.s3a.aws.credentials.provider",
                                     "org.apache.hadoop.fs.s3a.auth.IAMInstanceCredentialsProvider")
        else:
            builder = (builder.config("spark.hadoop.fs.s3a.access.key", creds.access_key)
                       .config("spark.hadoop.fs.s3a.secret.key", creds.secret_key)
                       .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                               "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider" if creds.token
                               else "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"))
            if creds.token:
                builder = builder.config("spark.hadoop.fs.s3a.session.token", creds.token)
        if creds.token:
            builder = builder.config("spark.indextables.aws.sessionToken", creds.token)
        self.spark = builder.getOrCreate()
        self.spark.sparkContext.setLogLevel("ERROR")

    def path(self, mode, fastfields="hybrid", source=None):
        suffix = "" if fastfields == "hybrid" else "-parquet-only"
        return f"{source or self.uri}/companion-{mode}{suffix}"

    def build(self, mode, fastfields="hybrid", target_input_size="2G", source=None):
        if mode not in {"string", "text"}:
            raise ValueError("Invalid description indexing mode.")
        source = source or self.uri
        rows = self.spark.sql(f"""
            BUILD INDEXTABLES COMPANION FOR PARQUET '{source}/data'
            INDEXING MODES ('message':'{mode}')
            FASTFIELDS MODE {fastfields.upper()}
            TARGET INPUT SIZE {target_input_size}
            AT LOCATION '{self.path(mode, fastfields, source)}'
        """).collect()
        return [row.asDict() for row in rows]

    def rollup(self, output, extra_source=None):
        sources = [self.uri] + ([extra_source] if extra_source else [])
        self.spark.read.parquet(*(f"s3a://{uri[5:]}/data" for uri in sources)).createOrReplaceTempView("events")
        rows = self.spark.sql("""
            SELECT CAST(to_date(ts) AS STRING) AS event_day, product, service,
                   count(payment_id) AS attempted,
                   count_if(payment_id IS NOT NULL AND status='failed') AS failed,
                   round(count_if(payment_id IS NOT NULL AND status='failed') /
                         greatest(count(payment_id), 1), 6) AS failure_rate,
                   round(percentile(latency_ms, 0.95), 3) AS p95_latency_ms
            FROM events GROUP BY 1,2,3
        """)
        output.parent.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory(dir=output.parent) as work:
            rows.coalesce(1).write.parquet(work + "/rollup")
            next(Path(work).glob("rollup/*.parquet")).replace(output)

    def query(self, mode, phrase, prewarm=False, details=False, day=None, product=None,
              fastfields="hybrid", push_scope=True, source=None, reuse=False):
        target = self.path(mode, fastfields, source)
        if prewarm and target not in self.prewarmed:
            self.spark.sql(f"PREWARM INDEXTABLES CACHE '{target}'").collect()
            self.prewarmed.add(target)
        if reuse:
            frame = self.reusable_frame(target, phrase, details, day, product, push_scope)
        else:
            frame = self.search_frame(target, phrase, details, day, product, push_scope)
        rows = frame.collect()
        if not push_scope:
            return [(row.event_id,) for row in rows if row.product == product and row.event_day == day]
        return [tuple(row) for row in rows]

    def transaction_version(self, target):
        if self.plan_client is None:
            self.plan_client = credentials().client("s3")
        bucket, path = dataset(target)
        prefix = f"{path}/_transaction_log/"
        pages = self.plan_client.get_paginator("list_objects_v2")
        return max((obj["Key"][len(prefix):] for page in
                    pages.paginate(Bucket=bucket, Prefix=prefix, Delimiter="/")
                    for obj in page.get("Contents", [])
                    if re.fullmatch(r"[0-9]{20}\.json", obj["Key"][len(prefix):])), default=None)

    def reusable_frame(self, target, *query):
        version = self.transaction_version(target)
        if target in self.plan_versions and self.plan_versions[target] != version:
            self.query_plans = {key: frame for key, frame in self.query_plans.items() if key[0] != target}
            rows = self.spark.sql(f"INVALIDATE INDEXTABLES TRANSACTION LOG CACHE FOR '{target}'").collect()
            if len(rows) != 1 or rows[0][1] not in {
                "Transaction log cache invalidated successfully", "Cache disabled",
                "Transaction log cache is disabled for this table",
            }:
                raise RuntimeError("Could not refresh the IndexTables transaction log.")
            self.plan_versions.pop(target)
        if version is None:
            return self.search_frame(target, *query)
        key = (target, *query)
        if key not in self.query_plans:
            self.query_plans[key] = self.search_frame(target, *query)
            self.plan_versions[target] = version
        return self.query_plans[key]

    def register_index(self, target):
        (self.spark.read.format(PROVIDER).option("spark.indextables.read.mode", "complete")
         .load(target).createOrReplaceTempView("events_index"))

    def raw_parity(self):
        self.spark.read.parquet(f"s3a://{self.uri[5:]}/data").createOrReplaceTempView("raw_events")
        return [(row.event_id,) for row in self.spark.sql("""
            SELECT event_id FROM raw_events WHERE message LIKE '%processor timeout%'
            AND product = 'card' AND ts >= TIMESTAMP '2026-01-14' AND ts < TIMESTAMP '2026-01-15'
            ORDER BY event_id
        """).collect()]

    def indexed_parity(self, mode, fastfields):
        return self.query(mode, "processor timeout", day="2026-01-14", product="card", fastfields=fastfields)

    def payment_counts(self, mode, fastfields, release):
        sources = [self.path(mode, fastfields)]
        if release:
            sources.append(self.path("text", "hybrid", release["source"]))
        output = {}
        for source in sources:
            self.register_index(source)
            for day, product, attempted, failed in self.spark.sql("""
                SELECT CAST(to_date(ts) AS STRING), product, count(payment_id),
                       count_if(payment_id IS NOT NULL AND status = 'failed')
                FROM events_index GROUP BY 1,2
            """).collect():
                counts = output.setdefault((day, product), [0, 0])
                counts[0] += attempted
                counts[1] += failed
        return [(day, product, *counts) for (day, product), counts in sorted(output.items())]

    def search_frame(self, target, phrase, details=False, day=None, product=None, push_scope=True):
        self.register_index(target)
        columns = ("event_id, CAST(ts AS STRING), product, service, customer_id, payment_id, status, "
                   "error_code, message, payload, latency_ms" if details else "event_id")
        if not push_scope:
            columns = "event_id, product, CAST(to_date(ts) AS STRING) AS event_day"
        suffix = " LIMIT 12" if details else ""
        filters = ""
        if day and push_scope:
            if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", day):
                raise ValueError("Use YYYY-MM-DD for the event day.")
            filters += f" AND ts >= TIMESTAMP '{day}' AND ts < TIMESTAMP '{day}' + INTERVAL 1 DAY"
        if product and push_scope:
            if product not in {"card", "bank", "auto"}:
                raise ValueError("Unknown product.")
            filters += f" AND product = '{product}'"
        return self.spark.sql(
            f"""SELECT {columns} FROM events_index WHERE message indexquery '"{phrase}"'{filters} ORDER BY event_id{suffix}"""
        )

    def count_matches(self, mode, phrase, day=None, product=None, fastfields="hybrid", source=None):
        return self.search_frame(self.path(mode, fastfields, source), phrase, day=day, product=product).count()

    def close(self):
        self.spark.stop()
