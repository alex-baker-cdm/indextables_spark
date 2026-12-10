import argparse
import json
from math import gcd

from engines import credentials, dataset, source_uri


def fixture_sql(rows, partitions=4):
    multiplier = 104729
    while gcd(rows, multiplier) != 1:
        multiplier += 2
    tokens = ", ".join(
        f"translate(base64(unhex(sha2(concat_ws(':', id, '{i}'), 256))), '+/=', 'xyz')"
        for i in range(12)
    )
    return f"""
        WITH events AS (
            SELECT id, pmod(id, 14) AS day, pmod(id DIV 14, 3) AS prod,
                   pmod(id DIV 42, 2) AS svc,
                   CASE WHEN pmod(id, 100003) = 0 THEN 350 ELSE 65 + pmod(id, 100) END AS latency_ms
            FROM range(0, {rows}, 1, {partitions})
        )
        SELECT id AS event_id,
               TIMESTAMP '2026-01-01 00:00:00' + make_interval(0,0,0,day,0,0,pmod(id,86400)) AS ts,
               element_at(array('card','bank','auto'), CAST(prod + 1 AS INT)) AS product,
               IF(svc = 0, 'payments', 'app') AS service,
               pmod(id, 80000) AS customer_id,
               IF(svc = 0, pmod((id - 265) * {multiplier}L + 265, {rows}), NULL) AS payment_id,
               IF(latency_ms > 200, 'failed', 'ok') AS status,
               IF(latency_ms > 200, 'PROCESSOR_TIMEOUT', 'NONE') AS error_code,
               concat_ws(' ', IF(latency_ms > 200, 'processor timeout', 'request complete'),
                         concat('event=', id), concat('merchant=', pmod(id, 39001)),
                         'synthetic gateway diagnostic segments', {tokens}) AS message,
               to_json(named_struct('gateway', 'gateway-v3', 'timeout_ms', 200)) AS payload,
               latency_ms
        FROM events
    """


def main():
    from pyspark.sql import SparkSession

    parser = argparse.ArgumentParser()
    parser.add_argument("--source", required=True, type=source_uri)
    parser.add_argument("--rows", required=True, type=int)
    parser.add_argument("--files", required=True, type=int)
    args = parser.parse_args()
    if args.rows <= 265 or args.files < 1:
        parser.error("Need at least 266 rows and one file.")
    bucket, key = dataset(args.source)
    client = credentials().client("s3")
    data_key = f"{key}/data/"
    if client.list_objects_v2(Bucket=bucket, Prefix=data_key, MaxKeys=1).get("KeyCount"):
        raise ValueError("Data prefix is already used; choose a new fixture.")
    spark = SparkSession.builder.appName("Wide synthetic payment events").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        frame = spark.sql(fixture_sql(args.rows, args.files))
        data = f"s3a://{bucket}/{data_key}"
        frame.write.option("compression", "zstd").parquet(data)
        parquet = [obj for page in client.get_paginator("list_objects_v2").paginate(
            Bucket=bucket, Prefix=data_key) for obj in page.get("Contents", [])
            if obj["Key"].endswith(".parquet")]
        manifest = {"rows": args.rows, "files": len(parquet), "generator": "wide-v1",
                    "data_bytes": sum(obj["Size"] for obj in parquet), "timeout_ms": 200,
                    "schema": frame.schema.simpleString()}
        client.put_object(Bucket=bucket, Key=f"{key}/manifest.json", Body=json.dumps(manifest))
        print(json.dumps(manifest), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
