#!/bin/bash
# Overnight watchdog: resume the leaf-keys matrix if it dies, then plot.
cd /home/dell/RDMARange/RdmaRangeLock || exit 1
DIR=experiments/logs/leaf-keys-six-protocols-2m21-hotuniq
LOG=$DIR/watchdog.log
mkdir -p "$DIR"
while true; do
  if grep -q '"status": "COMPLETE' "$DIR/campaign.json" 2>/dev/null; then
    echo "$(date -u) matrix finished" >> "$LOG"
    break
  fi
  if ! pgrep -f 'scripts/run_local_matrix.py' > /dev/null; then
    echo "$(date -u) matrix not running; resuming" >> "$LOG"
    setsid nohup ./scripts/run_local_matrix.py >> "$DIR/campaign.out" 2>&1 < /dev/null &
  fi
  sleep 60
done
python3 scripts/plot_leaf_keys_hotuniq.py >> "$LOG" 2>&1
echo "$(date -u) plots done" >> "$LOG"
