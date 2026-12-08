#!/bin/bash
set -euo pipefail
cd /home/dell/RdmaRangeLock
manifest=reports/thread-scaling-manifest.txt
: > "$manifest"
for t in 1 2 4 8 16 32 64; do
  echo "=== NO-WAIT THREADS=$t ==="
  log=/tmp/scale_${t}.log
  python3 -u scripts/benchmark_leaf_range_kvl_ycsbe.py --threads "$t" --wait-policy no-wait --isolation strict | tee "$log"
  dir=$(grep -o 'RESULT_DIR=.*' "$log" | head -1 | cut -d= -f2)
  echo "$t $dir" >> "$manifest"
done
echo "THREAD_SCALING_DONE"
