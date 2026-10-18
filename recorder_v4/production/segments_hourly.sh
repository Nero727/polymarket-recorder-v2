#!/bin/bash
# Book validation worker on the box (DESIGN_QUALITY_OPS.md sections A, A5, A6; QMS #129 R1, R6, #133, #137):
# segments_unit.py for the pending session-hours of the last 20 h, oldest first, in bounded batches.  cron wakes it every
# 10 min; a run takes the shared heavy lock or exits, starts new units only while it is younger than LEASE_S and at most
# MAX_UNITS of them, then releases the lock (QMS #137 P1, R2).  Before every unit: no restore is waiting (restore_test.sh
# writes $Q/.heavy.want while it waits for the lock; the worker yields and starts nothing), >= 6.5 GB free disk, and a
# successful scope query shows no validation stage scope.  The pending list is recomputed before every unit; an hour that
# is deferred, not ready or failed backs off for BACKOFF_MIN minutes so other eligible hours get their turn, MAX_DEFER
# consecutive deferrals end the batch, exit 4 (a stage not confirmed gone) or an error ends it at once (R4).  Hours that
# left the 20 h window without a result get an explicit `unvalidated` record (segments_unit.py sweep, R4).  The unit
# runs at low priority and starts each stage (G10, segments.py) in its own named scope with a memory cap (no swap), half
# a core and a RuntimeMaxSec, after a memory admission check; it stops a stage at once on recorder memory pressure and
# logs every decision to $OUT/decisions.jsonl (P3).  The nightly maintenance window 00:00-02:59 UTC is kept free (QMS
# #130 Q130-2): this script exits inside it and the unit launches a stage only if its enforced end falls before 00:00
# UTC.  Results to Drive "Recorder v4 quality/segments" when something new was written (upload bounded to 10 min).
# Logs are bounded: this log rotates once at 20 MB, decisions.jsonl at 5 MB.
# cron (ubuntu): */10 * * * * /home/ubuntu/rv4_quality/segments_hourly.sh >> /home/ubuntu/rv4_quality/segments_hourly.log 2>&1
set -u -o pipefail
Q=/home/ubuntu/rv4_quality; OUT=$Q/segments; RAW=/srv/rv4prod/raw/dev; PKG=/home/ubuntu/rv4_7b
LOG=$Q/segments_hourly.log
LEASE_S=2400; MAX_UNITS=3; BACKOFF_MIN=20; MAX_DEFER=2; DISK_MIN=6500000000
now() { date -u +%FT%TZ; }
case $(date -u +%H) in 00|01|02) exit 0;; esac      # QMS #129 R6: never alongside the nightly maintenance; catch-up later
want() { [ -n "$(find $Q/.heavy.want -mmin -180 2>/dev/null)" ]; }      # a restore waits for the lock (stale after 3 h)
want && { echo "$(now) a restore is waiting for the heavy lock; yielded"; exit 0; }
exec 9> $Q/.heavy.lock
flock -n 9 || { echo "$(now) another heavy job runs (restore or a validation batch); skipped"; exit 0; }
[ "$(stat -c %s $LOG 2>/dev/null || echo 0)" -le 20000000 ] || mv -f $LOG $LOG.1    # bounded log (#137 R5)
mkdir -p $OUT/.backoff
find $OUT -maxdepth 1 -type d -name 'segview_*' -mmin +180 -exec rm -rf {} + 2>/dev/null   # a killed unit's view (no
find $OUT/.backoff -type f -mmin +1440 -delete 2>/dev/null                                 # unit runs: the lock is ours)
pending() {   # pending HOUR: 0 when a session with chunks of HOUR has no result yet
  local sd sid
  for sd in $RAW/session_*; do
    ls "$sd" | grep -q "_${1}_" || continue
    sid=${sd##*/session_}
    [ -e "$OUT/session_$sid/segments_${sid}_$1.json" ] || return 0
  done
  return 1
}
sw=$(/usr/bin/python3 -I $Q/segments_unit.py sweep $RAW $OUT 2>&1) || echo "$(now) sweep failed: ${sw:0:300}"
[ -z "$sw" ] || echo "$sw"
swept=$(printf '%s\n' "$sw" | grep -c '^aged out ')
G10ARG=""; [ "${G10:-on}" = on ] && [ -e $Q/g10_bound.py ] && G10ARG="--g10 $Q/g10_bound.py"   # QMS #133; G10=off disables
n=0; d=0; start=$(date +%s)
while [ $n -lt $MAX_UNITS ] && [ $(( $(date +%s) - start )) -lt $LEASE_S ]; do
  want && { echo "$(now) a restore is waiting; the batch yields (#137 R2)"; break; }
  free=$(df --output=avail -B1 / | tail -1)
  [ "$free" -ge $DISK_MIN ] || { echo "$(now) free space $free below 6.5 GB; the batch ends"; break; }
  live=$(systemctl list-units --type=scope --state=active,activating,deactivating --no-legend --plain 'rv4-g10-*' 'rv4-seg-*') \
    || { echo "$(now) the scope query failed; the batch ends (QMS #134r1-3)"; break; }
  [ -z "$live" ] || { echo "$(now) a validation stage scope still runs (QMS #134 Q134-4); the batch ends"; break; }
  h=""
  for k in $(seq 20 -1 2); do                    # oldest first, recomputed before every unit (#137 R4)
    c=$(date -u -d "$k hours ago" +%Y%m%d%H)
    [ -z "$(find $OUT/.backoff/$c -mmin -$BACKOFF_MIN 2>/dev/null)" ] || continue
    pending $c && { h=$c; break; }
  done
  [ -n "$h" ] || break
  # each stage in its own capped, named scope (built by segments_unit.py)
  nice -n 19 /usr/bin/python3 -I $Q/segments_unit.py $RAW $h $OUT $PKG $Q/segments.py \
    --registry $RAW/market_registry.json $G10ARG
  rc=$?
  echo "$(now) $h exit $rc"
  case $rc in
    0) n=$((n+1)); d=0;;
    3) touch $OUT/.backoff/$h; d=$((d+1)); [ $d -lt $MAX_DEFER ] || break;;   # deferred or not ready: back off
    *) touch $OUT/.backoff/$h; break;;          # 4: a stage not confirmed gone; 1: an error
  esac
done
if [ $n -gt 0 ] || [ "$swept" -gt 0 ] || [ -e $OUT/.upload_failed ]; then
  if timeout 600 rclone copy $OUT "drive:Recorder v4 quality/segments" --immutable --filter "- segview_*/**" \
      --filter "+ *.json" --filter "+ *.segments.jsonl.gz" --filter "- *" -q; then      # one ordered filter list
    rm -f $OUT/.upload_failed
  else
    touch $OUT/.upload_failed; echo "$(now) upload failed (kept locally; the next run retries)"
  fi
fi
exit 0
