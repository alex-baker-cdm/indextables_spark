#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 2 ]]; then
    echo "Usage: $0 s3://bucket/prefix rows [rows ...]" >&2
    exit 2
fi

base=${1%/}
shift
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

aws s3 cp "$base/artifacts/case-search.tar.gz" "$work/case-search.tar.gz" --only-show-errors
aws s3 cp "$base/artifacts/indextables.jar" "$work/indextables.jar" --only-show-errors
tar -xzf "$work/case-search.tar.gz" -C "$work"

python3 -m venv "$work/venv"
"$work/venv/bin/python" -m pip install boto3 duckdb==1.4.4 PyYAML==6.0.3
export PYSPARK_DRIVER_PYTHON="$work/venv/bin/python"

for rows in "$@"; do
    samples=5
    if [[ $rows == 200000000 ]]; then
        samples=20
    fi
    spark-submit --master yarn --deploy-mode client --jars "$work/indextables.jar" \
        "$work/demo/case-search/scale_benchmark.py" --master yarn \
        --source "$base/$rows" --rows "$rows" --samples "$samples" --prepare \
        --work "$work/scale" --output "$base/results/$rows.json"
done
