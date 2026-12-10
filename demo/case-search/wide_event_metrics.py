import argparse
import json
from collections import defaultdict
from pathlib import Path

from engines import credentials, dataset, source_uri


def cpu_by_group(events):
    stages = defaultdict(set)
    tasks = defaultdict(dict)
    successful = set()
    for line in events:
        event = json.loads(line)
        kind = event["Event"]
        if kind == "SparkListenerJobStart":
            group = (event.get("Properties") or {}).get("spark.jobGroup.id")
            if group:
                stages[group].update(event["Stage IDs"])
        elif kind == "SparkListenerStageCompleted":
            stage = event["Stage Info"]
            if not stage.get("Failure Reason"):
                successful.add((stage["Stage ID"], stage["Stage Attempt ID"]))
        elif kind == "SparkListenerTaskEnd" and event["Task End Reason"]["Reason"] == "Success":
            stage = (event["Stage ID"], event["Stage Attempt ID"])
            tasks[stage][event["Task Info"]["Index"]] = event["Task Metrics"]["Executor CPU Time"]
    return {group: sum(sum(tasks[stage].values()) for stage in successful if stage[0] in ids) / 1e9
            for group, ids in stages.items()}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", required=True, type=source_uri)
    parser.add_argument("--result", required=True)
    parser.add_argument("--events", required=True, type=Path)
    args = parser.parse_args()
    bucket, key = dataset(args.source)
    name = f"{key}/results/{args.result}.json"
    client = credentials().client("s3")
    report = json.load(client.get_object(Bucket=bucket, Key=name)["Body"])
    with (args.events / report["application_id"]).open() as events:
        cpu = cpu_by_group(events)
    for result in report["queries"].values():
        for engine in result.values():
            for sample in engine["samples"]:
                sample["executor_cpu_seconds"] = cpu.get(sample["job_group"])
    client.put_object(Bucket=bucket, Key=name, Body=json.dumps(report))


if __name__ == "__main__":
    main()
