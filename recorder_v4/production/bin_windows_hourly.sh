#!/bin/bash
# Hourly per-window Binance trade-id evidence (bin_windows.py; DESIGN_RESEARCH_READY.md H4; QMS #153): for every
# segments result of the main namespace without a bin_windows output, oldest hour first, at most MAX per run, runs
# bin_windows.py in a scope capped at 300 MB and half a core at the lowest priority (as coverage_hourly.sh).  Exit 3
# (not ready), 4 (no input) and 5 (inputs changed) write nothing and are retried on the next run.  Read-only on the
# raw tree and the segments results.  Outputs are written once, so the Drive upload is --immutable.
# cron (ubuntu): 32 * * * * /home/ubuntu/rv4_quality/bin_windows_hourly.sh >> /home/ubuntu/rv4_quality/bin_windows_hourly.log 2>&1
set -u -o pipefail
Q=/home/ubuntu/rv4_quality; OUT=$Q/bin_windows; RAW=/srv/rv4prod/raw/dev; MAX=${MAX:-40}
exec 9> $Q/.bin_windows.lock; flock -n 9 || { echo "$(date -u +%FT%TZ) previous run still active; skipped"; exit 0; }
mkdir -p $OUT
n=0
for r in $(ls $Q/segments/session_*/segments_*_??????????.json 2>/dev/null | awk -F_ '{print $NF, $0}' | sort | cut -d' ' -f2); do
  b=$(basename $r .json); sid_h=${b#segments_}
  [ -e $OUT/bin_windows_$sid_h.json ] && continue
  [ $n -ge $MAX ] && break
  n=$((n + 1))
  sudo -n systemd-run --quiet --scope -p MemoryMax=300M -p MemorySwapMax=0 -p CPUQuota=50% -p RuntimeMaxSec=1200 \
    sudo -n -u ubuntu nice -n 19 ionice -c3 /usr/bin/python3 -I $Q/bin_windows.py $RAW $r $OUT
  echo "$(date -u +%FT%TZ) $sid_h exit $?"
done
rclone copy $OUT "drive:Recorder v4 quality/bin_windows" --immutable --include "bin_windows_*.json" -q \
  || echo "$(date -u +%FT%TZ) bin_windows upload failed (kept locally; next run retries)"
exit 0
