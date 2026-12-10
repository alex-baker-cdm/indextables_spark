#!/usr/bin/env bash
set -euo pipefail

base=$1
stage=$2
shift 2
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
aws s3 cp "$base/artifacts/case-search.tar.gz" "$work/case-search.tar.gz" --only-show-errors
tar -xzf "$work/case-search.tar.gz" -C "$work"
python3 -m venv "$work/venv"
"$work/venv/bin/python" -m pip install boto3 duckdb==1.4.4 PyYAML==6.0.3
export PYSPARK_DRIVER_PYTHON="$work/venv/bin/python"
jar="$work/indextables.jar"
download_jar() {
    aws s3 cp "$base/artifacts/indextables.jar" "$jar" --only-show-errors
    printf '%s  %s\n' 71f8bff0267c811641c8893433b52693f448774bad36f278260593060769dec2 "$jar" | sha256sum --check
}
if [[ $stage == generate ]]; then
    spark-submit --master yarn --deploy-mode client \
        --conf spark.dynamicAllocation.enabled=false --num-executors 4 \
        --executor-cores 5 --executor-memory 24g --conf spark.executor.memoryOverhead=12g \
        "$work/demo/case-search/wide_payment_events.py" \
        --source "$base/$1" --rows "$1" --files "$2"
elif [[ $stage == build ]]; then
    download_jar
    spark-submit --master yarn --deploy-mode client --jars "$jar" \
        --conf spark.dynamicAllocation.enabled=false --num-executors 4 \
        --executor-cores 5 --executor-memory 24g --conf spark.executor.memoryOverhead=12g \
        "$work/demo/case-search/build_emr_wide.py" \
        --source "$base/$1" --mode "$2" --work "$work/scale"
elif [[ $stage == benchmark ]]; then
    download_jar
    mkdir "$work/events"
    aws s3 cp "$base/artifacts/wide-metrics.jar" "$work/wide-metrics.jar" --only-show-errors
    source_uri="$base/$1"
    mode=$2
    cache=$3
    phase=$4
    shift 4
    if [[ $phase == warm || $phase == repeat ]]; then
        queries=("")
    else
        queries=("$@")
    fi
    benchmark_query() {
        local query=$1 trial=$2
        result="${mode,,}-$cache-$phase${query:+-$query}"
        [[ $trial == 0 ]] || result+="-trial$trial"
        opts=()
        if [[ $cache == explicit ]]; then
            opts+=(--conf "spark.indextables.cache.disk.path=/mnt/tmp/indextables-wide-${work##*/}-$result")
        elif [[ $cache != default ]]; then
            exit 2
        fi
        query_args=()
        [[ -z $query ]] || query_args+=(--query "$query")
        status=0
        spark-submit --master yarn --deploy-mode client --jars "$jar,$work/wide-metrics.jar" \
            --conf spark.dynamicAllocation.enabled=false --num-executors 4 \
            --executor-cores 5 --executor-memory 24g --conf spark.executor.memoryOverhead=12g \
            --conf spark.eventLog.enabled=true --conf spark.eventLog.compress=false \
            --conf spark.indextables.read.aggregation.arrowFfi.enabled=true \
            --conf "spark.eventLog.dir=file://$work/events" "${opts[@]}" \
            "$work/demo/case-search/benchmark_emr_wide.py" \
            --source "$source_uri" --mode "$mode" --cache "$cache" --phase "$phase" \
            --work "$work/scale" --cold-trial "$trial" "${query_args[@]}" || status=$?
        if aws s3 ls "$source_uri/results/$result.json" >/dev/null; then
            "$PYSPARK_DRIVER_PYTHON" "$work/demo/case-search/wide_event_metrics.py" \
                --source "$source_uri" --result "$result" --events "$work/events"
        fi
        ((status == 0)) || exit "$status"
    }
    trials=${WIDE_COLD_TRIALS:-0}
    [[ $phase == cold ]] || trials=0
    IFS=, read -r -a trial_ids <<< "$trials"
    for trial in "${trial_ids[@]}"; do
        for query in "${queries[@]}"; do
            benchmark_query "$query" "$trial"
        done
    done
else
    printf 'Unknown stage: %s\n' "$stage" >&2
    exit 2
fi
