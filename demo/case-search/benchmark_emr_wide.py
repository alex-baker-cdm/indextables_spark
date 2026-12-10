import argparse
import json
from pathlib import Path
from statistics import median
from time import perf_counter

from build_emr_wide import index_path
from case_search import p95
from engines import SparkEngine, credentials, dataset, source_uri
from scale_benchmark import QUERIES, SCOPE, scan_metrics


PROJECTIONS = {
    "row": "event_id, CAST(ts AS STRING), product, service, customer_id, payment_id, "
           "status, error_code, message, payload, latency_ms",
    "sum": "SUM(event_id)",
}
CHECKSUM = "COUNT(*), SUM(event_id), MIN(event_id), MAX(event_id)"
NAMES = ("rare_error", "common_scoped", "row", "payment_id", "sum")


def repeat_ids(phase, name, samples):
    if phase == "cold" or name == "zero":
        return range(1)
    return range(-1 if phase == "repeat" else 0, samples)


def query_sql(name, index):
    base = name if name in QUERIES else "payment_id"
    condition = QUERIES[base][int(index)]
    if name == "common_scoped":
        condition += f" AND {SCOPE}"
    if name == "zero":
        condition = "payment_id = -1"
    table = "events_index" if index else "raw_events"
    return f"SELECT {PROJECTIONS.get(name, CHECKSUM)} FROM {table} WHERE {condition}"


def metrics(sc):
    return {key: dict(value) for key, value in
            sc._jvm.benchmark.WideMetrics.snapshot(sc._jsc).items()}


def report_sample(engine, name, index, phase, repeat):
    spark = engine.spark
    sc = spark.sparkContext
    before = metrics(sc)
    label = f"{phase}/{name}/{'index' if index else 'spark'}/{repeat}"
    sc.setJobGroup(label, label)
    start = perf_counter()
    try:
        frame = spark.sql(query_sql(name, index))
        rows = [list(row) for row in frame.collect()]
        wall_ms = round((perf_counter() - start) * 1000, 3)
    finally:
        sc.setLocalProperty("spark.jobGroup.id", None)
        sc.setLocalProperty("spark.job.description", None)
    after = metrics(sc)
    if before.keys() != after.keys():
        raise RuntimeError(f"Executor membership changed while measuring {label}.")
    deltas = {executor: {key: n - before[executor].get(key, 0) for key, n in counts.items()}
              for executor, counts in after.items()}
    plan = frame._jdf.queryExecution().executedPlan()
    return {"job_group": label, "wall_ms": wall_ms, "rows": rows, "per_jvm": deltas,
            "s3_bytes_instrumented": sum(delta["native_s3_bytes"] + delta["s3a_bytes"]
                                        for delta in deltas.values()),
            "scan": scan_metrics(plan)}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", type=source_uri, required=True)
    parser.add_argument("--mode", choices=("HYBRID", "DISABLED"), required=True)
    parser.add_argument("--phase", choices=("cold", "warm", "repeat"), required=True)
    parser.add_argument("--query", choices=NAMES, required=False)
    parser.add_argument("--cache", choices=("default", "explicit"), required=True)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--samples", type=int, default=5)
    parser.add_argument("--cold-trial", type=int, default=0)
    args = parser.parse_args()
    if args.phase == "cold" and not args.query:
        parser.error("Run one cold query per fresh Spark application.")
    bucket, key = dataset(args.source)
    client = credentials().client("s3")
    engine = SparkEngine(args.source, None, args.work, "yarn")
    spark = engine.spark
    sc = spark.sparkContext
    try:
        target = index_path(args.source, args.mode)
        sc.setLogLevel("INFO")
        spark.read.parquet(f"s3a://{bucket}/{key}/data").createOrReplaceTempView("raw_events")
        engine.register_index(target)
        report = {"mode": args.mode, "phase": args.phase, "cache": args.cache,
                  "application_id": sc.applicationId, "queries": {}}
        if args.phase == "warm":
            print("Starting PREWARM INDEXTABLES CACHE", flush=True)
            report["prewarm"] = [row.asDict() for row in spark.sql(
                f"PREWARM INDEXTABLES CACHE '{target}' FOR SEGMENTS "
                "(TERM_DICT, POSTINGS, FAST_FIELD)").collect()]
            print("PREWARM INDEXTABLES CACHE returned", flush=True)
        queries = (args.query,) if args.query else (*NAMES, "zero")
        output = f"{key}/results/{args.mode.lower()}-{args.cache}-{args.phase}"
        if args.query:
            output += f"-{args.query}"
        if args.cold_trial:
            output += f"-trial{args.cold_trial}"
        for name in queries:
            results = {"spark": [], "index": []}
            for repeat in repeat_ids(args.phase, name, args.samples):
                order = (False, True) if repeat % 2 else (True, False)
                measured = {idx: report_sample(engine, name, idx, args.phase, repeat) for idx in order}
                raw, idx = measured[False]["rows"], measured[True]["rows"]
                if name != "zero" and (not raw or raw != idx or raw[0][0] is None or
                                      (name not in PROJECTIONS and raw[0][0] <= 0)):
                    raise AssertionError(f"Known-positive parity failed: {name}: {raw!r} != {idx!r}")
                if repeat >= 0:
                    results["spark"].append(measured[False])
                    results["index"].append(measured[True])
            report["queries"][name] = {
                k: {"samples": v, "p50_ms": median(s["wall_ms"] for s in v),
                    "p95_ms": p95([s["wall_ms"] for s in v])} for k, v in results.items()}
            client.put_object(Bucket=bucket, Key=f"{output}.json", Body=json.dumps(report, default=str))
    finally:
        engine.close()


if __name__ == "__main__":
    main()
