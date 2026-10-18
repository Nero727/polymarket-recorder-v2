#!/bin/bash
# Hourly coverage and provenance (DESIGN_QUALITY_OPS.md section B; QMS #129 R2, R3, R6): coverage.py for both
# namespaces, the previous complete hour and up to 5 earlier hours still without a result (oldest first, so each hour
# can seed the next), each in a scope capped at 300 MB and half a core at the lowest priority.  Also uploads the
# daily chrony extract (health_chrony.sh, root).  Results to Drive "Recorder v4 quality/coverage" and ".../health"
# (the health folder by health_upload.py, which also replaces a grown append-only file; QMS #151).
# cron (ubuntu): 12 * * * * /home/ubuntu/rv4_quality/coverage_hourly.sh >> /home/ubuntu/rv4_quality/coverage_hourly.log 2>&1
set -u -o pipefail
Q=/home/ubuntu/rv4_quality; OUT=$Q/coverage; RAW=/srv/rv4prod/raw
exec 9> $Q/.coverage.lock; flock -n 9 || { echo "$(date -u +%FT%TZ) previous run still active; skipped"; exit 0; }
mkdir -p $OUT
for ns in dev second; do
  [ -d $RAW/$ns ] || continue
  td=$Q/timing; [ $ns = second ] && td=$Q/timing_second
  for k in 6 5 4 3 2 1; do
    h=$(date -u -d "$k hours ago" +%Y%m%d%H)
    [ -e $OUT/coverage_${ns}_$h.json ] && continue
    sudo -n systemd-run --quiet --scope -p MemoryMax=300M -p MemorySwapMax=0 -p CPUQuota=50% -p RuntimeMaxSec=1200 \
      sudo -n -u ubuntu nice -n 19 ionice -c3 /usr/bin/python3 -I $Q/coverage.py $RAW $ns $h $OUT \
      --registry $RAW/$ns/market_registry.json --timing-dir $td
    echo "$(date -u +%FT%TZ) $ns $h exit $?"
  done
done
rclone copy $OUT "drive:Recorder v4 quality/coverage" --immutable --include "coverage_*.json" -q \
  || echo "$(date -u +%FT%TZ) coverage upload failed (kept locally; next run retries)"
[ -d $Q/health ] && { /usr/bin/python3 -I $Q/health_upload.py $Q/health "drive:Recorder v4 quality/health" \
  || echo "$(date -u +%FT%TZ) health upload incomplete (kept locally; next run retries)"; }   # QMS #151: grown files too
exit 0
