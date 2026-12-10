import argparse
import json
import os
import re
from collections import defaultdict
from pathlib import Path
from statistics import median
from time import perf_counter

from case_search import p95, result
from engines import DEFAULT_SOURCE, PHRASES, SparkEngine


def ms(start):
    return round(1000 * (perf_counter() - start), 3)


def profile(engine, target, phrase):
    print("PHASE provider_load_and_view_ms", flush=True)
    start = perf_counter()
    engine.register_index(target)
    phases = {"provider_load_and_view_ms": ms(start)}
    print("PHASE sql_analysis_ms", flush=True)
    start = perf_counter()
    frame = engine.spark.sql(f"""SELECT event_id FROM events_index WHERE message indexquery '"{phrase}"' ORDER BY event_id""")
    qe = frame._jdf.queryExecution()
    qe.analyzed()
    phases["sql_analysis_ms"] = ms(start)
    for label, call in (("optimization_ms", qe.optimizedPlan), ("physical_planning_ms", qe.executedPlan),
                        ("collect_ms", frame.collect)):
        print(f"PHASE {label}", flush=True)
        start = perf_counter()
        call()
        phases[label] = ms(start)
    return phases


def profile_metadata(engine, target):
    jvm = engine.spark.sparkContext._jvm
    session = engine.spark._jsparkSession
    path = jvm.org.apache.hadoop.fs.Path(target)
    factory = jvm.io.indextables.spark.transaction.TransactionLogFactory
    start = perf_counter()
    log = factory.create(path, session, jvm.org.apache.spark.sql.util.CaseInsensitiveStringMap(
        jvm.java.util.Collections.emptyMap()))
    metadata = log.getMetadata()
    transaction = ms(start)
    start = perf_counter()
    jvm.org.apache.spark.sql.types.DataType.fromJson(metadata.schemaString())
    return {"transaction_metadata_ms": transaction, "schema_parse_ms": ms(start)}


def scheduler_samples(log_path):
    group_stages, stages = defaultdict(set), {}
    for line in log_path.read_text().splitlines():
        event = json.loads(line)
        if event["Event"] == "SparkListenerJobStart":
            group = (event.get("Properties") or {}).get("spark.jobGroup.id", "")
            if group.startswith("profile-"):
                group_stages[group].update(event["Stage IDs"])
        elif event["Event"] == "SparkListenerStageSubmitted":
            info = event["Stage Info"]
            stages[info["Stage ID"]] = [info["Submission Time"], None]
        elif event["Event"] == "SparkListenerTaskStart":
            stage = stages.get(event["Stage ID"])
            if stage is not None and stage[1] is None:
                stage[1] = event["Task Info"]["Launch Time"]
    return {
        "stage_submit_to_first_task_ms": [
            sum(stages[ident][1] - stages[ident][0] for ident in ids
                if ident in stages and stages[ident][1] is not None)
            for _, ids in sorted(group_stages.items())
        ],
    }


def scan_samples(log_path):
    samples = []
    phase = None
    for line in log_path.read_text().splitlines():
        if re.match(r"PROFILE \d+$", line):
            samples.append({"scan_ms": 0.0, "split_filter_ms": 0.0, "split_planning_ms": 0.0})
            phase = None
        if line.startswith("PHASE "):
            phase = line.split()[1]
        if not samples:
            continue
        if "ReadPipelineMetrics path=" in line:
            samples[-1]["scan_ms"] += float(re.search(r"total=([\d.]+)ms", line)[1])
        if "INFO ScanPlanningMetrics: " in line:
            samples[-1]["split_filter_ms"] += float(re.search(r"nativeFiltering=([\d.]+)ms", line)[1])
            elapsed = float(re.search(r"totalPlan=([\d.]+)ms", line)[1])
            samples[-1]["split_planning_ms"] += elapsed
            key = f"split_planning_within_{phase}"
            samples[-1][key] = samples[-1].get(key, 0.0) + elapsed
    return {key: [round(row.get(key, 0.0), 3) for row in samples]
            for key in sorted(set().union(*samples))}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--jar", type=Path, required=True)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--log", type=Path, required=True, help="Path to the redirected stdout and stderr.")
    args = parser.parse_args()
    args.work.mkdir(parents=True, exist_ok=True)
    event_dir = args.work.resolve() / "spark-events"
    event_dir.mkdir()
    os.environ["PYSPARK_SUBMIT_ARGS"] = (
        f"--conf spark.eventLog.enabled=true --conf spark.eventLog.dir={event_dir.as_uri()} "
        "--conf 'spark.redaction.regex=(?i)secret|password|token|access[._-]?key' pyspark-shell"
    )
    engine = SparkEngine(DEFAULT_SOURCE, args.jar, args.work.resolve())
    app_id = engine.spark.sparkContext.applicationId
    engine.spark.sparkContext.setLogLevel("INFO")
    try:
        target = engine.path("text")
        references = {phrase: engine.query("text", phrase) for phrase in PHRASES}
        for phrase in PHRASES:
            assert engine.query("text", phrase, reuse=True) == references[phrase]
        samples = {"before": [], "after": [], "phases": [], "version_list_ms": [], "noop_ms": []}
        for i in range(30):
            phrase = PHRASES[i % len(PHRASES)]
            for reuse in (False, True) if i // len(PHRASES) % 2 == 0 else (True, False):
                print(f"SEARCH {i} reuse={reuse}", flush=True)
                start = perf_counter()
                rows = engine.query("text", phrase, reuse=reuse)
                samples["after" if reuse else "before"].append(ms(start))
                assert rows == references[phrase], (i, phrase, reuse)
        for i in range(30):
            print(f"PROFILE {i}", flush=True)
            engine.spark.sparkContext.setJobGroup(f"profile-{i:02d}", "Search phase profile")
            phases = profile(engine, target, PHRASES[i % len(PHRASES)])
            print("PHASE independent_probes", flush=True)
            phases.update(profile_metadata(engine, target))
            samples["phases"].append(phases)
            start = perf_counter()
            engine.transaction_version(target)
            samples["version_list_ms"].append(ms(start))
            engine.spark.sparkContext.setJobGroup(f"noop-{i:02d}", "Spark query floor")
            start = perf_counter()
            engine.spark.range(1, numPartitions=1).collect()
            samples["noop_ms"].append(ms(start))
    finally:
        engine.close()
    event_log = event_dir / app_id
    if event_log.is_file():
        samples.update(scheduler_samples(event_log))
    samples.update(scan_samples(args.log))
    series = {key: values for key, values in samples.items() if key != "phases"}
    series.update({key: [row[key] for row in samples["phases"]] for key in samples["phases"][0]})
    summary = {key: {"p50_ms": round(median(values), 3), "p95_ms": p95(values)}
               for key, values in series.items()}
    result(args.output, {"samples": samples, "summary": summary,
                         "parity": {phrase: len(rows) for phrase, rows in references.items()}})
    print(json.dumps(summary), flush=True)


if __name__ == "__main__":
    main()
