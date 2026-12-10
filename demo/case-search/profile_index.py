import argparse
import json
from pathlib import Path
from time import perf_counter

from engines import DEFAULT_SOURCE, PHRASES, SparkEngine


def ms(start):
    return round(1000 * (perf_counter() - start), 3)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--jar", type=Path, required=True)
    parser.add_argument("--work", type=Path, required=True)
    args = parser.parse_args()
    work = args.work.resolve()
    work.mkdir(parents=True, exist_ok=True)
    start = perf_counter()
    engine = SparkEngine(DEFAULT_SOURCE, args.jar.resolve(), work)
    print(json.dumps({"session_start_ms": ms(start)}), flush=True)
    engine.spark.sparkContext.setLogLevel("INFO")
    try:
        fastfields = "hybrid"
        target = engine.path("text", fastfields=fastfields)
        for phrase in PHRASES:
            engine.query("text", phrase, fastfields=fastfields)
        for i in range(9):
            phrase = PHRASES[i % len(PHRASES)]
            start = perf_counter()
            floor = engine.spark.sql("SELECT id FROM range(1)")
            floor.collect()
            floor_ms = ms(start)
            print(f"PROFILE BEGIN {i}", flush=True)
            start = perf_counter()
            frame = engine.search_frame(target, phrase)
            setup = ms(start)
            step = perf_counter()
            frame._jdf.queryExecution().executedPlan()
            planning = ms(step)
            step = perf_counter()
            rows = frame.collect()
            collection = ms(step)
            print(json.dumps({"sample": i, "phrase": phrase, "rows": len(rows),
                              "floor_ms": floor_ms, "view_dataframe_ms": setup,
                              "planning_ms": planning, "collect_ms": collection,
                              "total_ms": ms(start)}), flush=True)
    finally:
        engine.close()


if __name__ == "__main__":
    main()
