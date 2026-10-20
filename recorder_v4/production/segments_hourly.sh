#!/bin/bash
# Book validation worker on the box (DESIGN_QUALITY_OPS.md sections A, A5, A6; QMS #129 R1, R6, #133, #137, #138).
# cron wakes it every 10 min; a run takes the shared heavy lock or exits and works in a bounded batch: new work starts
# only while the run is younger than LEASE_S, at most MAX_UNITS unit ATTEMPTS per run; then the lock is released.  Every
# work item -- the sweep, then one SESSION-HOUR per unit (segments_unit.py --session) -- passes the same gates first
# (#138 Q138-1): the worker is not switched off ($Q/.worker_off, set by rollback_worker.sh), no restore is waiting
# (restore_test.sh writes $Q/.heavy.want while it waits for the lock: the worker yields), >= 6.5 GB free disk, and a
# successful scope query shows no validation stage scope.  The pending session-hours of the last 20 h are recomputed
# before every unit, oldest first; a session-hour that is deferred, not ready or failed backs off for BACKOFF_MIN
# minutes so other eligible ones get their turn, MAX_DEFER consecutive deferrals end the batch, exit 4 (a stage not
# confirmed gone) or an error ends it at once (#137 R4).  The sweep (segments_unit.py sweep) gives every session-hour
# that left the 20 h window without a result an explicit `unvalidated` record (#137 R4, #138 Q138-2, #138r1): it runs
# in its own capped scope (rv4-sweep-*: 200 MB, no swap, half a core, RuntimeMaxSec 300 s), traverses every day seal
# from SWEEP_SINCE until all its session-hours have a result (then marks the day accounted), at most 2 such seals per
# run, then the session directories; it stops resumably at SWEEP_MAX records, the batch deadline, a waiting restore,
# the off switch or the disk reserve, checked before every seal, directory and record.  Its lines go to this log as
# they are written.  The unit runs at low priority, each stage (G10,
# segments.py) in its own named scope with a memory cap (no swap), half a core and a RuntimeMaxSec, after a memory
# admission check; it stops a stage at once on recorder memory pressure and logs every decision to $OUT/decisions.jsonl.
# Handoff bound for a waiting restore (#138 Q138-1): the flag is checked before every item, so at most the running unit
# remains -- G10 1800 s (+300 s backstop, ~105 s stop confirmation) + 30 s scope check + wait 600 s (+ one poll) +
# segments 2400 s (+300 s, ~105 s) + 30 s -- plus the upload (timeout 300 s): <= ~100 min of the restore's 2 h wait.
# Under the lock, the package copy is checked against its manifest first (QMS #160r2): a mismatch means no batch.
# The nightly maintenance window 00:00-02:59 UTC is kept free (QMS #130 Q130-2).  Results go to Drive "Recorder v4
# quality/segments" when something new was written.  Logs are bounded: this log rotates once at 20 MB, decisions.jsonl
# at 5 MB.
# cron (ubuntu): */10 * * * * /home/ubuntu/rv4_quality/segments_hourly.sh >> /home/ubuntu/rv4_quality/segments_hourly.log 2>&1
set -u -o pipefail
Q=/home/ubuntu/rv4_quality; OUT=$Q/segments; RAW=/srv/rv4prod/raw/dev; PKG=/home/ubuntu/rv4_7b; SEALS=/var/lib/rv4_seal/dev
LOG=$Q/segments_hourly.log
LEASE_S=2400; MAX_UNITS=3; BACKOFF_MIN=20; MAX_DEFER=2; DISK_MIN=6500000000; SWEEP_MAX=48
SWEEP_SINCE=20261016                               # the first day of hourly validation (DESIGN_QUALITY_OPS.md A)
now() { date -u +%FT%TZ; }
case $(date -u +%H) in 00|01|02) exit 0;; esac      # QMS #129 R6: never alongside the nightly maintenance; catch-up later
off() { [ -e $Q/.worker_off ]; }                                         # rollback_worker.sh: no new batch, no new item
want() { [ -n "$(find $Q/.heavy.want -mmin -180 2>/dev/null)" ]; }      # a restore waits for the lock (stale after 3 h)
off && { echo "$(now) the worker is switched off (.worker_off); skipped"; exit 0; }
want && { echo "$(now) a restore is waiting for the heavy lock; yielded"; exit 0; }
exec 9> $Q/.heavy.lock
flock -n 9 || { echo "$(now) another heavy job runs (restore or a validation batch); skipped"; exit 0; }
# QMS #160r2: the package copy must match its manifest before anything in this batch reads it.  A package install that
# was interrupted, or whose restore failed, leaves a mixed copy, and that fails here: no sweep, no unit, no evidence,
# this record; every later run checks again.  Every installer that changes $PKG holds this lock while it changes it.
(cd $PKG && sha256sum -c --quiet --strict SHA256SUMS) > /dev/null 2>&1 \
  || { echo "$(now) the package $PKG does not match its manifest (an install interrupted or a restore failed); no batch"; exit 0; }
[ "$(stat -c %s $LOG 2>/dev/null || echo 0)" -le 20000000 ] || mv -f $LOG $LOG.1    # bounded log (#137 R5)
mkdir -p $OUT/.backoff
find $OUT -maxdepth 1 -type d -name 'segview_*' -mmin +180 -exec rm -rf {} + 2>/dev/null   # a killed unit's view (no
find $OUT/.backoff -type f -mmin +1440 -delete 2>/dev/null                                 # unit runs: the lock is ours)
gate() {   # the gates before every work item (#137 R1, R2; #138 Q138-1, Q138-2): 0 = go
  off && { echo "$(now) the worker is switched off; the batch ends"; return 1; }
  want && { echo "$(now) a restore is waiting; the batch yields (#137 R2)"; return 1; }
  local free live
  free=$(df --output=avail -B1 / | tail -1)
  [ "$free" -ge $DISK_MIN ] || { echo "$(now) free space $free below 6.5 GB; the batch ends"; return 1; }
  live=$(systemctl list-units --type=scope --state=active,activating,deactivating --no-legend --plain 'rv4-g10-*' 'rv4-seg-*' \
          'rv4-sweep-*') || { echo "$(now) the scope query failed; the batch ends (QMS #134r1-3)"; return 1; }
  [ -z "$live" ] || { echo "$(now) a validation stage scope still runs (QMS #134 Q134-4); the batch ends"; return 1; }
  return 0
}
next_item() {   # the oldest pending session-hour outside its backoff: prints "HOUR SESSION_DIR"
  local k c sd sid
  for k in $(seq 20 -1 2); do
    c=$(date -u -d "$k hours ago" +%Y%m%d%H)
    for sd in $RAW/session_*; do
      # no pipe: under pipefail "ls | grep -q" fails at random when ls gets SIGPIPE after grep's early exit (exit 141),
      # which skipped hours that have chunks (found 2026-10-18; the runner had it since QMS #129)
      [ -n "$(find "$sd" -maxdepth 1 -name "*_${c}_*" -print -quit 2>/dev/null)" ] || continue
      sid=${sd##*/session_}
      [ -e "$OUT/session_$sid/segments_${sid}_$c.json" ] && continue
      [ -z "$(find $OUT/.backoff/${c}_$sid -mmin -$BACKOFF_MIN 2>/dev/null)" ] || continue
      echo "$c session_$sid"; return 0
    done
  done
  return 1
}
start=$(date +%s); deadline=$((start + LEASE_S))
G10ARG=""; [ "${G10:-on}" = on ] && [ -e $Q/g10_bound.py ] && G10ARG="--g10 $Q/g10_bound.py"   # QMS #133; G10=off disables
swept=0; n=0; ok=0; d=0
if gate; then
  sc=rv4-sweep-$(date +%s)-$$                     # its own capped scope (#138r1-1): memory and run time are bounded
  { sudo -n systemd-run --quiet --scope --unit $sc -p MemoryMax=200M -p MemorySwapMax=0 -p CPUQuota=50% \
      -p RuntimeMaxSec=300 sudo -n -u ubuntu nice -n 19 ionice -c3 \
      /usr/bin/python3 -I $Q/segments_unit.py sweep $RAW $OUT --seals $SEALS --since $SWEEP_SINCE --max $SWEEP_MAX \
      --deadline $deadline --want $Q/.heavy.want --off $Q/.worker_off 2>&1 \
      || { rc=$?; echo "$(now) sweep failed or stopped by its scope limits (exit $rc; the next run resumes)"; }; } \
      | tee $OUT/.sweep.out
  sudo -n systemctl reset-failed $sc.scope > /dev/null 2>&1
  swept=$(grep -c '^aged out ' $OUT/.sweep.out)
  while [ $n -lt $MAX_UNITS ] && [ $(date +%s) -lt $deadline ]; do
    gate || break
    item=$(next_item) || break
    h=${item% *}; s=${item#* }
    n=$((n+1))                                     # every attempt counts (#138)
    # each stage in its own capped, named scope (built by segments_unit.py); one session-hour per call
    nice -n 19 /usr/bin/python3 -I $Q/segments_unit.py $RAW $h $OUT $PKG $Q/segments.py --session $s \
      --registry $RAW/market_registry.json $G10ARG
    rc=$?
    echo "$(now) $h $s exit $rc"
    case $rc in
      0) ok=$((ok+1)); d=0;;
      3) touch $OUT/.backoff/${h}_${s#session_}; d=$((d+1)); [ $d -lt $MAX_DEFER ] || break;;   # deferred / not ready
      *) touch $OUT/.backoff/${h}_${s#session_}; break;;   # 4: a stage not confirmed gone; 1: an error
    esac
  done
fi
if [ $ok -gt 0 ] || [ "$swept" -gt 0 ] || [ -e $OUT/.upload_failed ]; then
  if timeout 300 rclone copy $OUT "drive:Recorder v4 quality/segments" --immutable --filter "- segview_*/**" \
      --filter "+ *.json" --filter "+ *.segments.jsonl.gz" --filter "- *" -q; then      # one ordered filter list
    rm -f $OUT/.upload_failed
  else
    touch $OUT/.upload_failed; echo "$(now) upload failed (kept locally; the next run retries)"
  fi
fi
exit 0
