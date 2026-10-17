#!/bin/bash
# Hourly book validation on the box (DESIGN_QUALITY_OPS.md sections A, A5; QMS #129 R1, R6, #133): segments_unit.py for
# the oldest hours of the last 20 h without a result (oldest first, up to 3 per run while the run is younger than 25 min;
# the chunks stay local for 24 h), with G10 on the same view first unless G10=off or OUT/G10_OFF exists.  The unit runs
# at low priority and starts each stage (G10, segments.py) in its own named scope with a memory cap (no swap), half a
# core and a RuntimeMaxSec, after a memory admission check, and stops it at once on recorder memory pressure.
# Serialized with the restore test by the shared heavy lock (this job skips while it is held) and admitted only with
# >= 6.5 GB free disk.  The nightly maintenance window 00:00-02:59 UTC is kept free (QMS #130 Q130-2): this script exits
# inside it, and segments_unit.py launches a stage only if its enforced end (the scopes' RuntimeMaxSec) falls before
# 00:00 UTC, checked before every launch.  Results to Drive "Recorder v4 quality/segments".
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
live=$(systemctl list-units --type=scope --state=active,activating,deactivating --no-legend --plain 'rv4-g10-*' 'rv4-seg-*') \
  || { echo "$(date -u +%FT%TZ) the scope query failed; skipped (QMS #134r1-3)"; exit 0; }
[ -z "$live" ] || { echo "$(date -u +%FT%TZ) a validation stage scope still runs (QMS #134 Q134-4); skipped"; exit 0; }
G10ARG=""; [ "${G10:-on}" = on ] && [ -e $Q/g10_bound.py ] && G10ARG="--g10 $Q/g10_bound.py"   # QMS #133; G10=off disables
n=0; start=$(date +%s)
for k in $(seq 20 -1 2); do                   # oldest first; new units only while this run is younger than 25 min
  h=$(date -u -d "$k hours ago" +%Y%m%d%H)
  pending $h || continue
  # each stage in its own capped, named scope (built by segments_unit.py)
  nice -n 19 /usr/bin/python3 -I $Q/segments_unit.py $RAW $h $OUT $PKG $Q/segments.py \
    --registry $RAW/market_registry.json $G10ARG
  rc=$?
  echo "$(date -u +%FT%TZ) $h exit $rc"
  [ $rc = 0 ] || break                         # deferred / not ready (3), a stage not confirmed gone (4) or an error
  n=$((n+1)); [ $n -ge 3 ] && break
  [ $(( $(date +%s) - start )) -lt 1500 ] || break
done
[ $n -gt 0 ] || echo "$(date -u +%FT%TZ) nothing pending"
rclone copy $OUT "drive:Recorder v4 quality/segments" --immutable --filter "- segview_*/**" --filter "+ *.json" \
  --filter "+ *.segments.jsonl.gz" --filter "- *" -q \
  || echo "$(date -u +%FT%TZ) upload failed (kept locally; next run retries)"     # one ordered filter list
exit 0
