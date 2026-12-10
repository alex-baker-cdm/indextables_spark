import argparse
import json
from pathlib import Path
from time import perf_counter

from engines import SparkEngine, credentials, dataset, source_uri
from scale_benchmark import objects


def index_path(source, mode):
    return f"{source}/companion-{mode.lower()}"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", required=True, type=source_uri)
    parser.add_argument("--mode", required=True, choices=("HYBRID", "DISABLED"))
    parser.add_argument("--work", required=True, type=Path)
    args = parser.parse_args()
    args.work.mkdir(parents=True, exist_ok=True)
    target = index_path(args.source, args.mode)
    if objects(target):
        raise ValueError(f"Index prefix already exists: {target}")
    engine = SparkEngine(args.source, None, args.work, "yarn")
    sql = f"""
        BUILD INDEXTABLES COMPANION FOR PARQUET '{args.source}/data'
        INDEXING MODES ('message':'text')
        FASTFIELDS MODE {args.mode}
        TARGET INPUT SIZE 2G
        AT LOCATION '{target}'
    """
    try:
        start = perf_counter()
        jobs = [row.asDict() for row in engine.spark.sql(sql).collect()]
        wall_ms = round((perf_counter() - start) * 1000, 3)
        splits = sorted(obj["Size"] for obj in objects(target) if obj["Key"].endswith(".split"))
        if not splits:
            raise RuntimeError(f"No companion splits produced: {jobs}")
        report = {"target": target, "sql": sql.strip(), "jobs": jobs, "wall_ms": wall_ms,
                  "index_bytes": sum(splits), "split_sizes_bytes": splits}
        bucket, key = dataset(args.source)
        credentials().client("s3").put_object(
            Bucket=bucket, Key=f"{key}/build-{args.mode.lower()}.json",
            Body=json.dumps(report, default=str, indent=2))
        print(json.dumps(report, default=str), flush=True)
    finally:
        engine.close()


if __name__ == "__main__":
    main()
