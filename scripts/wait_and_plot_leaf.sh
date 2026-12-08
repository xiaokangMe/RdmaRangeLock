#!/bin/bash
cd /home/dell/RDMARange/RdmaRangeLock || exit 1
LOG=experiments/logs/leaf-keys-six-protocols-1t/waiter.log
while true; do
  if grep -q '"status": "COMPLETE"' experiments/logs/leaf-keys-six-protocols-1t/campaign.json 2>/dev/null; then
    echo "$(date -u) matrix complete" >> "$LOG"
    break
  fi
  if ! pgrep -f "run_local_matrix.py --resume" > /dev/null; then
    echo "$(date -u) matrix process gone without COMPLETE" >> "$LOG"
    exit 1
  fi
  sleep 30
done
python3 scripts/plot_leaf_keys_six.py >> "$LOG" 2>&1
echo "$(date -u) plots done" >> "$LOG"
