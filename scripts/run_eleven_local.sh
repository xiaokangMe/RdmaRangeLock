#!/usr/bin/env bash
# Run in a fresh directory. Each group records its own CSV and per-case logs.
set -euo pipefail
cd "$(dirname "$0")/.."
out=${1:?supply a new output directory}
shift
if [[ ${1:-} != --dry-run ]]; then
    mkdir "$out"
    git rev-parse HEAD > "$out/commit"
    cp build-rolex-native/rrl_workload_runner "$out/"
    sha256sum "$out/rrl_workload_runner" > "$out/binary.sha256"
fi
group() {
    echo "$(date -u +%FT%TZ) group=$1 keys=$2 max_attempts=$3 config=$4"
    python3 -u scripts/run_local_matrix.py --config "experiments/configs/$4.py" \
        --keys "$2" --max-attempts "$3" --build "$out" \
        --output "$out/$1.csv" --log-dir "$out/$1-log" "${@:5}"
}
group A 2097152 1000 eleven_local "$@"
group B 2097152 1 eleven_local "$@"
group C 100000 1000 eleven_local "$@"
group D 100000 1 eleven_local "$@"
group E 100000 1000 eleven_local_wide "$@"
group F 100000 1 eleven_local_wide "$@"
