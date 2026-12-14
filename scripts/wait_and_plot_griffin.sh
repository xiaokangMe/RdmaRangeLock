#!/bin/bash
# Wait for the Griffin 10k matrix, then plot on .66.
cd /home/dell/RDMARange/RdmaRangeLock || exit 1
DIR=experiments/logs/griffin-10k-1to64-20261213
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
python3 scripts/plot_griffin_10k.py >> "$LOG" 2>&1
echo "$(date -u) plots done" >> "$LOG"
