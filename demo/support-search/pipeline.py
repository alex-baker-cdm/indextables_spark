import json
import logging
import os
import re
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from sources import COLUMNS, REGIONS, TERMS, generate


LOGGER = logging.getLogger(__name__)
PROVIDER = "io.indextables.spark.core.IndexTables4SparkTableProvider"
EXTENSION = "io.indextables.extensions.IndexTablesSparkExtensions"
STEPS = ("reference", "export-east", "export-west", "index-east", "index-west", "parity")
ACTIVE = ("landing", "running")


class BatchInProgress(Exception):
    pass


def timestamp():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class Ledger:
    def __init__(self, path):
        self.path = path
        with closing(self.connection()) as conn, conn:
            conn.executescript("""
                PRAGMA journal_mode=WAL;
                CREATE TABLE IF NOT EXISTS runs (
                    batch_id TEXT PRIMARY KEY,
                    status TEXT NOT NULL,
                    discovered TEXT NOT NULL,
                    published TEXT,
                    parity TEXT
                );
                CREATE TABLE IF NOT EXISTS steps (
                    batch_id TEXT NOT NULL REFERENCES runs(batch_id),
                    step TEXT NOT NULL,
                    status TEXT NOT NULL,
                    updated TEXT NOT NULL,
                    PRIMARY KEY (batch_id, step)
                );
                CREATE TABLE IF NOT EXISTS sessions (
                    batch_id TEXT NOT NULL REFERENCES runs(batch_id),
                    region TEXT NOT NULL,
                    session_id TEXT NOT NULL,
                    url TEXT NOT NULL,
                    status TEXT NOT NULL,
                    PRIMARY KEY (batch_id, region)
                );
            """)

    def connection(self):
        conn = sqlite3.connect(self.path, timeout=10)
        conn.row_factory = sqlite3.Row
        return conn

    def claim(self, batch_id):
        with closing(self.connection()) as conn, conn:
            conn.execute("BEGIN IMMEDIATE")
            inserted = conn.execute(
                "UPDATE runs SET status = 'running' WHERE batch_id = ? AND status = 'landing'", (batch_id,),
            ).rowcount
            if not inserted and not self.active(conn):
                inserted = conn.execute("INSERT OR IGNORE INTO runs VALUES (?, 'running', ?, NULL, NULL)",
                                        (batch_id, timestamp())).rowcount
            if inserted:
                conn.executemany("INSERT INTO steps VALUES (?, ?, 'queued', ?)",
                                 [(batch_id, name, timestamp()) for name in STEPS])
            return bool(inserted)

    def reserve(self, batch_id):
        with closing(self.connection()) as conn, conn:
            conn.execute("BEGIN IMMEDIATE")
            if self.active(conn):
                raise BatchInProgress
            conn.execute("INSERT INTO runs VALUES (?, 'landing', ?, NULL, NULL)", (batch_id, timestamp()))

    def active(self, conn=None):
        if conn is None:
            with closing(self.connection()) as connection:
                return self.active(connection)
        return conn.execute("SELECT 1 FROM runs WHERE status IN (?, ?) LIMIT 1", ACTIVE).fetchone() is not None

    def release_landing(self, batch_id):
        with closing(self.connection()) as conn, conn:
            conn.execute("DELETE FROM runs WHERE batch_id = ? AND status = 'landing'", (batch_id,))

    def reconcile_landings(self, committed):
        with closing(self.connection()) as conn, conn:
            for (batch,) in conn.execute("SELECT batch_id FROM runs WHERE status = 'landing'").fetchall():
                if batch not in committed:
                    conn.execute("DELETE FROM runs WHERE batch_id = ?", (batch,))

    def resume(self):
        with closing(self.connection()) as conn, conn:
            conn.execute("""UPDATE steps SET status = 'queued', updated = ?
                            WHERE batch_id IN (SELECT batch_id FROM runs WHERE status = 'running')""", (timestamp(),))
            return [row[0] for row in conn.execute("SELECT batch_id FROM runs WHERE status = 'running'")]

    def step(self, batch_id, name, status):
        with closing(self.connection()) as conn, conn:
            conn.execute("UPDATE steps SET status = ?, updated = ? WHERE batch_id = ? AND step = ?",
                         (status, timestamp(), batch_id, name))

    def session(self, batch_id, region):
        with closing(self.connection()) as conn:
            row = conn.execute("SELECT * FROM sessions WHERE batch_id = ? AND region = ?", (batch_id, region)).fetchone()
            return dict(row) if row else None

    def save_session(self, batch_id, region, session_id, url, status):
        with closing(self.connection()) as conn, conn:
            conn.execute("""INSERT INTO sessions VALUES (?, ?, ?, ?, ?)
                            ON CONFLICT(batch_id, region) DO UPDATE SET status = excluded.status""",
                         (batch_id, region, session_id, url, status))

    def finish(self, batch_id, status, parity=None):
        with closing(self.connection()) as conn, conn:
            conn.execute("UPDATE steps SET status = 'skipped', updated = ? WHERE batch_id = ? AND status = 'queued'",
                         (timestamp(), batch_id))
            conn.execute("UPDATE runs SET status = ?, published = ?, parity = ? WHERE batch_id = ?",
                         (status, timestamp() if status == "published" else None,
                          json.dumps(parity) if parity is not None else None, batch_id))

    def recent(self):
        with closing(self.connection()) as conn:
            runs = conn.execute("SELECT * FROM runs ORDER BY rowid DESC LIMIT 15").fetchall()
            result = []
            for record in runs:
                run = dict(record)
                run["parity"] = json.loads(run["parity"]) if run["parity"] else None
                run["steps"] = [dict(row) for row in conn.execute(
                    "SELECT step, status, updated FROM steps WHERE batch_id = ? ORDER BY rowid", (run["batch_id"],)
                )]
                run["sessions"] = [dict(row) for row in conn.execute(
                    "SELECT region, session_id, url, status FROM sessions WHERE batch_id = ? ORDER BY region",
                    (run["batch_id"],),
                )]
                result.append(run)
            return result

    def published(self):
        with closing(self.connection()) as conn:
            return [row[0] for row in conn.execute("SELECT batch_id FROM runs WHERE status = 'published' ORDER BY rowid DESC")]


def words(text):
    return re.findall(r"[a-z0-9]+", text.lower())


class Index:
    def __init__(self, jar):
        self.jar = jar
        self.spark = None
        self.lock = threading.Lock()

    def session(self):
        with self.lock:
            if self.spark is None:
                from pyspark.sql import SparkSession

                os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
                self.spark = (
                    SparkSession.builder.master("local[4]").appName("Support case demo")
                    .config("spark.jars", str(self.jar))
                    .config("spark.sql.extensions", EXTENSION)
                    .config("spark.ui.enabled", "false")
                    .config("spark.sql.shuffle.partitions", "2")
                    .config("spark.sql.adaptive.enabled", "false")
                    .getOrCreate()
                )
                self.spark.sparkContext.setLogLevel("ERROR")
            return self.spark

    def build(self, source_path, index_path):
        spark = self.session().newSession()
        spark.read.parquet(str(source_path)).coalesce(1).write.format(PROVIDER).mode("overwrite").option(
            "spark.indextables.indexing.typemap.description", "text",
        ).save(str(index_path))

    def query(self, index_path, query_words, *, parity=False):
        spark = self.session().newSession()
        spark.read.format(PROVIDER).load(str(index_path)).createOrReplaceTempView("support_cases")
        if not query_words or any(not re.fullmatch(r"[a-z0-9]+", word) for word in query_words):
            raise ValueError("Index queries accept only letters and numbers.")
        mode = " AND ".join(query_words)
        if parity:
            mode = '"' + " ".join(query_words) + '"'
        where = f"WHERE description indexquery '{mode}'"
        if parity:
            where += " AND region = 'east'"
            rows = spark.sql(f"SELECT case_id, region FROM support_cases {where}").collect()
            counts = spark.sql(f"SELECT region, COUNT(*) AS count FROM support_cases {where} GROUP BY region").collect()
            return sorted((row.case_id, row.region) for row in rows), {row.region: row["count"] for row in counts}
        return [row.asDict() for row in spark.sql(
            f"SELECT {COLUMNS} FROM support_cases {where} ORDER BY case_id LIMIT 50"
        ).collect()]


class Coordinator:
    def __init__(self, root, source, index, poll_interval=1):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.source = source
        self.index = index
        self.ledger = Ledger(self.root / "ledger.sqlite3")
        self.poll_interval = poll_interval
        self.stop = threading.Event()
        self.land_lock = threading.Lock()

    def drop(self, seed):
        batch = uuid4().hex[:12]
        if not self.land_lock.acquire(blocking=False):
            raise BatchInProgress
        try:
            self.ledger.reserve(batch)
            try:
                self.land(batch, seed)
            except Exception:
                self.ledger.release_landing(batch)
                raise
        finally:
            self.land_lock.release()
        return batch

    def land(self, batch, seed):
        self.source.land(generate(batch, seed))

    def watch(self):
        for batch in self.ledger.resume():
            self.process(batch)
        while not self.stop.is_set():
            try:
                for (batch,) in self.pending():
                    if re.fullmatch(r"[0-9a-f]{12}", batch) and self.ledger.claim(batch):
                        self.process(batch)
            except Exception as exc:
                LOGGER.error("Source watcher paused: %s", type(exc).__name__)
            self.stop.wait(self.poll_interval)

    def pending(self):
        return self.source.pending()

    def track(self, batch, name, fn, *args):
        self.ledger.step(batch, name, "running")
        try:
            result = fn(*args)
        except Exception:
            self.ledger.step(batch, name, "could not complete")
            raise
        self.ledger.step(batch, name, "complete")
        return result

    def region(self, batch, region):
        parquet = self.root / batch / "parquet" / region
        parquet.mkdir(parents=True, exist_ok=True)
        self.track(batch, f"export-{region}", self.source.export, batch, region, parquet)
        self.track(batch, f"index-{region}", self.index.build, parquet, self.index_path(batch, region))

    def index_path(self, batch, region):
        return self.root / batch / "index" / region

    def compare(self, batch, expected, expected_counts):
        rows, counts = [], {}
        for region in REGIONS:
            result, summary = self.index.query(self.index_path(batch, region), TERMS, parity=True)
            rows.extend(result)
            for area, count in summary.items():
                counts[area] = counts.get(area, 0) + count
        expected_ids = sorted(case_id for case_id, _ in expected)
        actual_ids = sorted(case_id for case_id, _ in rows)
        return {
            "match": sorted(expected) == sorted(rows) and expected_counts == counts
                     and f"{batch}-needle" in actual_ids,
            "reference_ids": expected_ids,
            "index_ids": actual_ids,
            "reference_counts": expected_counts,
            "index_counts": counts,
            "needle": f"{batch}-needle",
        }

    def process(self, batch):
        try:
            self.prepare(batch)
            with ThreadPoolExecutor(max_workers=3, thread_name_prefix=batch) as bots:
                reference = bots.submit(self.track, batch, "reference", self.source.reference, batch)
                workers = [bots.submit(self.region, batch, region) for region in REGIONS]
                expected, expected_counts = reference.result()
                for worker in workers:
                    worker.result()
            parity = self.track(batch, "parity", self.compare, batch, expected, expected_counts)
            self.ledger.finish(batch, "published" if parity["match"] else "withheld", parity)
            LOGGER.info("Batch %s: %s, reference=%s index=%s", batch,
                        "published" if parity["match"] else "withheld", parity["reference_counts"], parity["index_counts"])
        except Exception as exc:
            self.ledger.finish(batch, "could not complete")
            LOGGER.error("Batch %s stopped: %s", batch, type(exc).__name__)

    def prepare(self, batch):
        pass

    def search(self, query):
        query_words = words(query)
        if not query_words or len(query_words) > 8:
            raise ValueError("Enter between one and eight search words.")
        published = self.ledger.published()
        if not published:
            return {"batch": None, "rows": []}
        batch = published[0]
        rows = [row for region in REGIONS for row in self.index.query(self.index_path(batch, region), query_words)]
        return {"batch": batch, "rows": sorted(rows, key=lambda row: row["case_id"])[:50]}
