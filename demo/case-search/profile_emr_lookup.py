import argparse
import json
from pathlib import Path
from time import perf_counter

from engines import SparkEngine, credentials, dataset, source_uri


def elapsed_ms(start):
    return round((perf_counter() - start) * 1000, 3)


def nodes(plan):
    name = plan.nodeName()
    if name == "AdaptiveSparkPlan":
        yield from nodes(plan.executedPlan())
    elif name.endswith("QueryStage"):
        yield from nodes(plan.plan())
    else:
        yield plan
        children = plan.children().iterator()
        while children.hasNext():
            yield from nodes(children.next())


def scan_metrics(plan):
    scans = []
    for node in nodes(plan):
        if "Scan" not in node.nodeName():
            continue
        entries = node.metrics().iterator()
        metrics = {}
        while entries.hasNext():
            entry = entries.next()
            metrics[entry._1()] = entry._2().value()
        scans.append({"node": node.nodeName(), "metrics": metrics})
    return scans


def command(spark, sql):
    return [r.asDict() for r in spark.sql(sql).collect()]


def probe(spark, target, needle, iteration, operator="="):
    indexed = target == "events_index"
    if indexed:
        command(spark, "RESET INDEXTABLES PROFILER")
        command(spark, "RESET INDEXTABLES PROFILER CACHE")
    started = perf_counter()
    frame = spark.sql(
        f"SELECT COUNT(*), SUM(event_id), MIN(event_id), MAX(event_id) "
        f"FROM {target} WHERE payment_id {operator} {needle}"
    )
    execution = frame._jdf.queryExecution()
    planned = execution.executedPlan()
    planning_ms = elapsed_ms(started)
    signature = tuple(frame.collect()[0])
    total_ms = elapsed_ms(started)
    if signature != (1, needle, needle, needle):
        raise ValueError(f"Unexpected signature for {target}, ID {needle}: {signature}")
    record = {
        "target": target, "payment_id": needle, "operator": operator, "iteration": iteration,
        "signature": signature,
        "wall_ms": total_ms, "driver_plan_construction_ms": planning_ms,
        "plan": planned.toString(), "scans": scan_metrics(planned),
    }
    if indexed:
        record["profile"] = command(spark, "DESCRIBE INDEXTABLES PROFILER")
        record["caches"] = command(spark, "DESCRIBE INDEXTABLES PROFILER CACHE")
    print(json.dumps(record), flush=True)
    return record


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", required=True, type=source_uri)
    parser.add_argument("--output", required=True)
    parser.add_argument("--work", required=True, type=Path)
    parser.add_argument("--samples", type=int, default=3)
    args = parser.parse_args()
    args.work.mkdir(parents=True, exist_ok=True)
    engine = SparkEngine(args.source, None, args.work.resolve(), "yarn")
    try:
        spark = engine.spark
        spark.sparkContext.setLogLevel("INFO")
        spark.read.parquet(f"s3a://{args.source[5:]}/data").createOrReplaceTempView("raw_events")
        engine.register_index(engine.path("text"))
        hosts = command(spark, "ENABLE INDEXTABLES PROFILER")
        records = [probe(spark, "events_index", 265, i) for i in range(args.samples)]
        records.append(probe(spark, "events_index", 265, 0, "<=>"))
        for needle in (265, 100000000):
            for i in range(args.samples):
                records.append(probe(spark, "raw_events", needle, i))
        result = {"source": args.source, "profiler_enabled": hosts, "queries": records}
        bucket, key = dataset(args.output)
        credentials().client("s3").put_object(Bucket=bucket, Key=key, Body=json.dumps(result, indent=2))
    finally:
        engine.close()


if __name__ == "__main__":
    main()
