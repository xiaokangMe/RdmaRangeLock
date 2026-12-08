#!/bin/bash
set -e
cd /home/dell/RdmaRangeLock
for p in no-wait wait-die wound-wait; do
  for t in 1 32; do
    echo "=== STRICT POLICY=$p THREADS=$t ==="
    python3 -u scripts/benchmark_leaf_range_kvl_ycsbe.py --threads $t --wait-policy $p --isolation strict
  done
done
for t in 1 32; do
  echo "=== READ-COMMITTED THREADS=$t ==="
  python3 -u scripts/benchmark_leaf_range_kvl_ycsbe.py --threads $t --wait-policy no-wait --isolation read-committed
done
echo "ALL_FINAL_SWEEPS_DONE"
