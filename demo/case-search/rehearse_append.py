import argparse
import json
from pathlib import Path
from uuid import uuid4

from engines import DEFAULT_SOURCE, SparkEngine, credentials, dataset


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--jar", type=Path, required=True)
    parser.add_argument("--work", type=Path, required=True)
    args = parser.parse_args()
    source = f"{DEFAULT_SOURCE}-append-rehearsal-{uuid4().hex}"
    bucket, prefix = dataset(source)
    s3 = credentials().client("s3")
    engine = SparkEngine(source, args.jar, args.work.resolve())
    spark = engine.spark
    target = engine.path("text")

    def write(day, first, end, mode):
        spark.range(first, end, numPartitions=1).selectExpr(
            "id AS event_id", f"TIMESTAMP '{day}' AS ts", "'bank' AS product",
            "'bank route rejected' AS message",
        ).write.mode(mode).parquet(f"s3a://{bucket}/{prefix}/data")

    try:
        write("2026-01-14", 0, 3, "error")
        engine.build("text")
        phrase = "bank route rejected"
        assert engine.query("text", phrase, reuse=True) == [(0,), (1,), (2,)]
        old_version = engine.plan_versions[target]
        old_plan = next(iter(engine.query_plans.values()))
        assert engine.query("text", phrase, reuse=True) == [(0,), (1,), (2,)]
        assert next(iter(engine.query_plans.values())) is old_plan
        write("2026-01-15", 3, 6, "append")
        engine.build("text")
        expected = [(i,) for i in range(6)]
        assert engine.query("text", phrase, reuse=True) == expected
        assert old_version < engine.plan_versions[target]
        new_plan = next(iter(engine.query_plans.values()))
        assert new_plan is not old_plan
        assert engine.query("text", phrase, reuse=True) == expected
        assert next(iter(engine.query_plans.values())) is new_plan
        print(json.dumps({"before_version": old_version, "after_version": engine.plan_versions[target],
                          "new_day_ids": [3, 4, 5], "rebuilt_then_reused": True}), flush=True)
    finally:
        engine.close()
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix + "/"):
            keys = [{"Key": obj["Key"]} for obj in page.get("Contents", [])]
            if keys:
                s3.delete_objects(Bucket=bucket, Delete={"Objects": keys})


if __name__ == "__main__":
    main()
