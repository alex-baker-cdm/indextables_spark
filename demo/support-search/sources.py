import os
import random
import re
from pathlib import Path

import duckdb


REGIONS = ("east", "west")
TERMS = ("delayed", "shipment")
COLUMNS = "case_id, region, category, description"
CASE_SCHEMA = """
    batch_id VARCHAR NOT NULL,
    case_id VARCHAR NOT NULL,
    region VARCHAR NOT NULL,
    category VARCHAR NOT NULL,
    description VARCHAR NOT NULL
"""


def generate(batch_id, seed):
    rng = random.Random(seed)
    cases = [
        (batch_id, f"{batch_id}-needle", "east", "delivery",
         "Customer reports a delayed shipment for the replacement item."),
    ]
    examples = [
        ("delivery", "Customer wants a shipment tracking update."),
        ("delivery", "Customer reports a delayed shipment after dispatch."),
        ("billing", "Customer asks about an invoice adjustment."),
        ("returns", "Customer requests a return label."),
    ]
    for region in REGIONS:
        for i in range(16):
            category, description = rng.choice(examples)
            cases.append((batch_id, f"{batch_id}-{region}-{i:02}", region, category, description))
    return cases


class Source:
    def pending(self):
        return self.read("SELECT DISTINCT batch_id FROM {table} ORDER BY batch_id")

    def cases(self, batch_id):
        return self.read(f"SELECT batch_id, {COLUMNS} FROM {{table}} WHERE batch_id = ? ORDER BY case_id", (batch_id,))

    def reference(self, batch_id):
        predicate = r"""WHERE batch_id = ? AND region = 'east'
              AND REGEXP_LIKE(description,
                '(^|.*[^a-zA-Z0-9])delayed shipment([^a-zA-Z0-9].*|$)')"""
        rows = self.read("SELECT case_id, region FROM {table} " + predicate + " ORDER BY case_id", (batch_id,))
        counts = self.read("SELECT region, COUNT(*) FROM {table} " + predicate + " GROUP BY region", (batch_id,))
        return rows, dict(counts)

    def read(self, sql, params=()):
        with self.connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(self.statement(sql), params)
                return cursor.fetchall()


class DuckSource(Source):
    label = "DuckDB · local reference"

    def __init__(self, root):
        self.path = str(root / "source.duckdb")

    def initialize(self):
        with self.connection() as conn:
            conn.execute(f"CREATE TABLE IF NOT EXISTS support_cases ({CASE_SCHEMA})")
            conn.execute("CREATE MACRO IF NOT EXISTS REGEXP_LIKE(value, pattern) AS regexp_full_match(value, pattern)")

    def connection(self):
        return duckdb.connect(self.path)

    def statement(self, sql):
        return sql.format(table="support_cases")

    def land(self, cases):
        with self.connection() as conn:
            conn.begin()
            conn.executemany("INSERT INTO support_cases VALUES (?, ?, ?, ?, ?)", cases)
            conn.commit()

    def export(self, batch_id, region, destination):
        with self.connection() as conn:
            conn.execute(
                f"COPY (SELECT {COLUMNS} FROM support_cases WHERE batch_id = $batch AND region = $region) "
                "TO ($destination) (FORMAT PARQUET)",
                {"batch": batch_id, "region": region, "destination": str(destination / "cases.parquet")},
            )


def snowflake_connect(**options):
    import snowflake.connector
    from cryptography.hazmat.primitives.serialization import (
        Encoding, NoEncryption, PrivateFormat, load_pem_private_key,
    )

    required = ("ACCOUNT", "USER", "WAREHOUSE", "PRIVATE_KEY")
    missing = [f"SNOWFLAKE_{key}" for key in required if not os.getenv(f"SNOWFLAKE_{key}")]
    if missing:
        raise ValueError("Missing environment values: " + ", ".join(missing))
    pem = os.environ["SNOWFLAKE_PRIVATE_KEY"].replace("\\n", "\n").encode()
    if not pem.startswith(b"-----BEGIN ") and len(pem) < 4096 and Path(os.fsdecode(pem)).is_file():
        pem = Path(os.fsdecode(pem)).read_bytes()
    password = os.getenv("SNOWFLAKE_PRIVATE_KEY_FILE_PWD")
    key = load_pem_private_key(pem, password.encode() if password and b"ENCRYPTED" in pem else None)
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"], user=os.environ["SNOWFLAKE_USER"],
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"], authenticator="SNOWFLAKE_JWT",
        private_key=key.private_bytes(Encoding.DER, PrivateFormat.PKCS8, NoEncryption()),
        paramstyle="qmark", login_timeout=12, network_timeout=20, client_session_keep_alive=False,
        **{"platform_detection_timeout_seconds": 0.0, **options},
    )


class SnowSource(Source):
    label = "Snowflake · warehouse reference"
    table = "DEVIN_SUPPORT_CASE_DEMO"

    def initialize(self):
        self.options = {}
        for field in ("database", "schema"):
            value = os.getenv(f"SNOWFLAKE_{field.upper()}", "")
            if not re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*", value):
                raise ValueError(f"Set SNOWFLAKE_{field.upper()} to a dedicated demo {field} identifier.")
            self.options[field] = value.upper()
        if role := os.getenv("SNOWFLAKE_ROLE"):
            self.options["role"] = role
        with self.connection() as conn, conn.cursor() as cursor:
            cursor.execute(f"CREATE TABLE IF NOT EXISTS {self.table} ({CASE_SCHEMA})")

    def connection(self):
        return snowflake_connect(**self.options)

    def statement(self, sql):
        return sql.format(table=self.table)

    def land(self, cases):
        with self.connection() as conn, conn.cursor() as cursor:
            conn.autocommit(False)
            cursor.executemany(f"INSERT INTO {self.table} VALUES (?, ?, ?, ?, ?)", cases)
            conn.commit()

    def export(self, batch_id, region, destination):
        if not re.fullmatch(r"[0-9a-f]{12}", batch_id) or region not in REGIONS:
            raise ValueError("Unexpected demo batch or partition.")
        stage = f"@~/devin_support_demo/{batch_id}/{region}/"
        with self.connection() as conn, conn.cursor() as cursor:
            cursor.execute(
                f"""COPY INTO {stage}
                FROM (SELECT case_id AS "case_id", region AS "region",
                             category AS "category", description AS "description"
                      FROM {self.table} WHERE batch_id = ? AND region = ?)
                FILE_FORMAT = (TYPE = PARQUET) HEADER = TRUE OVERWRITE = TRUE""",
                (batch_id, region),
            )
            cursor.execute(f"GET {stage} '{destination.as_uri()}/'")
        if not list(destination.glob("*.parquet")):
            raise RuntimeError("Snowflake unload produced no local Parquet files.")
