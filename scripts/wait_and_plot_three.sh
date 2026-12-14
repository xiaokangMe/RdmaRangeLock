#!/bin/bash
# Wait for the three-protocol shared-index matrix, then plot on .66.
cd /home/dell/RDMARange/RdmaRangeLock || exit 1
DIR=experiments/logs/three-protocols-shared-index-1to64-20261213
LOG=$DIR/waiter.log
mkdir -p "$DIR"
while true; do
  if grep -q '"status": "COMPLETE' "$DIR/campaign.json" 2>/dev/null; then
    echo "$(date -u) matrix complete" >> "$LOG"
    break
  fi
  if ! pgrep -f '^python3 ./scripts/run_local_matrix.py' > /dev/null; then
    echo "$(date -u) matrix process gone without COMPLETE" >> "$LOG"
    exit 1
  fi
  sleep 45
done
python3 scripts/plot_six_protocols_2m21.py \
  experiments/results/three-protocols-shared-index-1to64-20261213.csv \
  experiments/figures/three-protocols-shared-index-1to64-20261213 >> "$LOG" 2>&1
echo "$(date -u) plots done" >> "$LOG"
