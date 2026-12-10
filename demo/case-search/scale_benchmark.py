import argparse
import json
import math
import os
import random
from pathlib import Path
from time import perf_counter

from case_search import p95, result
from engines import SparkEngine, credentials, dataset, manifest, seed, source_uri


QUERIES = {
    "payment_id": ("payment_id = 265", "payment_id = 265"),
    "rare_error": ("message LIKE '%processor timeout%' AND payload LIKE '%gateway-v3%'",
                   """message indexquery '"processor timeout"' AND payload LIKE '%gateway-v3%'"""),
    "common_scoped": ("message LIKE '%request complete%' AND payload LIKE '%gateway-v3%'",
                      """message indexquery '"request complete"' AND payload LIKE '%gateway-v3%'"""),
}
SCOPE = "ts >= TIMESTAMP '2026-01-14' AND ts < TIMESTAMP '2026-01-15' AND product = 'card'"


def objects(uri):
    bucket, key = dataset(uri)
    client = credentials().client("s3")
    return [obj for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=key + "/")
            for obj in page.get("Contents", [])]


def scan_metrics(plan):
    if plan.nodeName() == "AdaptiveSparkPlan":
        return scan_metrics(plan.executedPlan())
    if plan.nodeName().endswith("QueryStage"):
        return scan_metrics(plan.plan())
    output = []
    metrics = {}
    entries = plan.metrics().iterator()
    while entries.hasNext():
        entry = entries.next()
        if entry._1() in {"numFiles", "filesSize", "numberOfFiles", "numOutputRows"}:
            metrics[entry._1()] = entry._2().value()
    if "Scan" in plan.nodeName() and metrics:
        output.append({"node": plan.nodeName(), **metrics})
    children = plan.children().iterator()
    while children.hasNext():
        output.extend(scan_metrics(children.next()))
    return output


def request(engine, name, index):
    condition = QUERIES[name][int(index)]
    if name == "common_scoped":
        condition += f" AND {SCOPE}"
    table = "events_index" if index else "raw_events"
    # Bounded result for both engines; count and checksum must agree.
    frame = engine.spark.sql(f"SELECT COUNT(*), SUM(event_id), MIN(event_id), MAX(event_id) FROM {table} WHERE {condition}")
    return frame, tuple(frame.collect()[0])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", required=True, type=source_uri)
    parser.add_argument("--rows", required=True, type=int)
    parser.add_argument("--jar", help="JAR path/URI; omit when supplied by spark-submit --jars.")
    parser.add_argument("--master", default=os.getenv("CASE_SEARCH_SPARK_MASTER", "local[4]"))
    parser.add_argument("--work", type=Path, default=Path(".local/scale"))
    parser.add_argument("--output", required=True, help="Local JSON path or s3://bucket/key.json.")
    parser.add_argument("--samples", type=int, default=5)
    parser.add_argument("--prepare", action="store_true", help="Spark operator seeds and builds an isolated fixture.")
    args = parser.parse_args()
    if args.samples < 3:
        parser.error("At least three samples are required.")
    args.work.mkdir(parents=True, exist_ok=True)
    engine = SparkEngine(args.source, args.jar, args.work.resolve(), args.master)
    build = None
    try:
        if args.prepare:
            seed(args.source, args.rows, engine, 200)
            started = perf_counter()
            build = {"jobs": engine.build("text", fastfields="hybrid", target_input_size="64M"),
                     "wall_ms": round(1000 * (perf_counter() - started), 3)}
            print(json.dumps({"build": build}), flush=True)
        fixture = manifest(args.source)
        if fixture["rows"] != args.rows or fixture["timeout_ms"] != 200:
            raise ValueError("Expected the requested fixture size and the baseline timeout.")
        engine.spark.read.parquet(f"s3a://{args.source[5:]}/data").createOrReplaceTempView("raw_events")
        engine.register_index(engine.path("text", "hybrid"))
        latency = {}
        for name in QUERIES:
            expected = request(engine, name, False)[1]
            actual = request(engine, name, True)[1]
            if expected != actual:
                raise ValueError(f"{name}: count/checksum/min/max differ: {expected} vs {actual}")
            samples = {False: [], True: []}
            metrics = {}
            for i in range(args.samples):
                order = [False, True]
                random.Random(i).shuffle(order)
                for index in order:
                    start = perf_counter()
                    frame, actual = request(engine, name, index)
                    samples[index].append(round(1000 * (perf_counter() - start), 3))
                    if actual != expected:
                        raise ValueError(f"{name}: timed query disagrees with reference.")
                    metrics[index] = scan_metrics(frame._jdf.queryExecution().executedPlan())
            latency[name] = {"signature": expected}
            for index, label in ((False, "spark_parquet"), (True, "indextables")):
                values = samples[index]
                latency[name][label] = {"p50_ms": sorted(values)[math.ceil(len(values) / 2) - 1],
                                        "p95_ms": p95(values), "samples_ms": values,
                                        "scan_metrics": metrics[index]}
            print(name, json.dumps(latency[name]), flush=True)
        inventory = objects(args.source)
        data = [obj for obj in inventory if "/data/" in obj["Key"]]
        index = [obj for obj in inventory if "/companion-text/" in obj["Key"]]
        size = sum(obj["Size"] for obj in data)
        report = {"source": args.source, "spark_master": args.master, "dataset": fixture, "data_bytes": size,
                             "index_bytes": sum(obj["Size"] for obj in index), "build": build,
                             "latency": latency,
                             "snowflake_estimate_usd_month": {"data": size / 1e12 * 23,
                                                               "search_storage_100pct": size / 1e12 * 23}}
        if args.output.startswith("s3://"):
            bucket, key = dataset(args.output)
            credentials().client("s3").put_object(Bucket=bucket, Key=key, Body=json.dumps(report, indent=2))
        else:
            result(Path(args.output), report)
    finally:
        engine.close()


if __name__ == "__main__":
    main()
