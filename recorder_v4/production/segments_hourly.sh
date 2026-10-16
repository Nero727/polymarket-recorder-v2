#!/bin/bash
# Hourly book validation on the box (DESIGN_QUALITY_OPS.md section A; QMS #129 R1, R6): segments_unit.py for the oldest
# hours of the last 20 h without a result (at most 2 per run, oldest first; the chunks stay local for 24 h).  The unit
# runs at low priority; segments.py itself runs in a scope capped at 400 MB (no swap), half a core and 40 min
# (RuntimeMaxSec), so a killed run is recorded as "unvalidated: run failed".  Serialized with the restore test by the
# shared heavy lock (this job skips while it is held) and admitted only with >= 6.5 GB free.  The nightly maintenance
# window 00:00-02:59 UTC is kept free (QMS #130 Q130-2): this script exits inside it, and segments_unit.py launches a
# validation only if its enforced end (RuntimeMaxSec=2400) falls before 00:00 UTC, checked at every launch.  Results to Drive
# "Recorder v4 quality/segments".
# cron (ubuntu): 50 * * * * /home/ubuntu/rv4_quality/segments_hourly.sh >> /home/ubuntu/rv4_quality/segments_hourly.log 2>&1
set -u -o pipefail
Q=/home/ubuntu/rv4_quality; OUT=$Q/segments; RAW=/srv/rv4prod/raw/dev; PKG=/home/ubuntu/rv4_7b
case $(date -u +%H) in 00|01|02) echo "$(date -u +%FT%TZ) nightly maintenance window (sync, seals, stage 3); skipped"
  exit 0;; esac                                     # QMS #129 R6: never alongside the nightly maintenance; catch-up later
exec 9> $Q/.heavy.lock
flock -n 9 || { echo "$(date -u +%FT%TZ) another heavy job runs (restore or validation); skipped"; exit 0; }
free=$(df --output=avail -B1 / | tail -1)
[ "$free" -ge 6500000000 ] || { echo "$(date -u +%FT%TZ) free space $free below 6.5 GB; skipped"; exit 0; }
mkdir -p $OUT
pending() {   # pending HOUR: 0 when a session with chunks of HOUR has no result yet
  local sd sid
  for sd in $RAW/session_*; do
    ls "$sd" | grep -q "_${1}_" || continue
    sid=${sd##*/session_}
    [ -e "$OUT/session_$sid/segments_${sid}_$1.json" ] || return 0
  done
  return 1
}
PREFIX="sudo -n systemd-run --quiet --scope -p MemoryMax=400M -p MemorySwapMax=0 -p CPUQuota=50% -p RuntimeMaxSec=2400 sudo -n -u ubuntu nice -n 19 ionice -c3"
n=0
for k in $(seq 20 -1 2); do
  h=$(date -u -d "$k hours ago" +%Y%m%d%H)
  pending $h || continue
  nice -n 19 /usr/bin/python3 -I $Q/segments_unit.py $RAW $h $OUT $PKG $Q/segments.py \
    --registry $RAW/market_registry.json --prefix "$PREFIX"
  echo "$(date -u +%FT%TZ) $h exit $?"
  n=$((n+1)); [ $n -ge 2 ] && break
done
[ $n -gt 0 ] || echo "$(date -u +%FT%TZ) nothing pending"
rclone copy $OUT "drive:Recorder v4 quality/segments" --immutable --filter "- segview_*/**" --filter "+ *.json" \
  --filter "+ *.segments.jsonl.gz" --filter "- *" -q \
  || echo "$(date -u +%FT%TZ) upload failed (kept locally; next run retries)"     # one ordered filter list
exit 0
