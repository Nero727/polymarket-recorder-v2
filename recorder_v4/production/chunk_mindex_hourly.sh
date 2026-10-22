#!/bin/bash
# Hourly m-index (chunk_mindex.py; DESIGN_RESEARCH_READY.md H1 plan r5 section 3 with the r2 R4 runner ledger; QMS
# #165r5, #166): every finalized pm (dev) and pmb (second) chunk the box lists gets a ledger record and, before the raw
# sync deletes a dev chunk or the stage-3 prune removes a full pmb chunk, its exact min/max m (a compacted pmb chunk
# through the verified rebuild).  Read-only on the raw tree.
#   - Silent in the nightly maintenance window (00:00-02:59 UTC), like the worker.  CUTOFF is 23:58 UTC: every scope
#     is launched with RuntimeMaxSec chosen so that its enforced end (RuntimeMaxSec + TimeoutStopSec, SIGTERM then
#     SIGKILL) lies before CUTOFF, the batch's before CUTOFF - SETTLE_S so its settle fits too; a step without enough
#     time is not launched (QMS #166 R3).
#   - Every step runs in its own capped scope: 200 MiB, no swap, nice 19, ionice idle.  The bookkeeping steps get half
#     a core; the batch gets one core (QMS #168): it runs only while it holds the heavy lock, so the worker's G10 (one
#     core, #162) cannot run at the same time.  Cron tries twice an hour (:17 and :47); MAX 120 chunks per batch.
#   - 1 `ledger`: discovery (every manifest that cannot be listed gets a durable record), the day seals of $SEALS
#     (QMS #169: every sealed chunk of this boot's sessions gets a record; one no longer on the box is `gone`), new
#     chunks pending, disagreements with the published entries recovered, stale attempts settled.
#   - 2 `run` (select, then batch) in its scope: the Python process takes the heavy lock (flock -n, as R4 says) on
#     its own descriptor, so the lock is held exactly as long as the batch process lives, also if this shell dies or
#     the scope is being stopped (QMS #166 R2); busy (exit 75) -> `defer` (each pending record counts it).  The
#     batch's cooperative deadline is RuntimeMaxSec - 60 s.  After the pending chunks it reads `gone` ones from
#     $DRIVE (QMS #169): rclone runs as its child inside the scope and inherits the lock descriptor.
#   - 3 Once the scope is empty (waited for at most TimeoutStopSec + 5 s after its command returned; still active ->
#     no settle now, the next ledger settles the attempt when it is stale), `settle` records every chunk's outcome
#     with the batch's exit code and the scope's Result (oom-kill, timeout).
#   - The run's outcome goes to this log and to mindex/.status/last_run.json (atomic); the ledger summary is
#     mindex/.status/ledger.json.
# cron (ubuntu): 17,47 * * * * /home/ubuntu/rv4_quality/chunk_mindex_hourly.sh >> /home/ubuntu/rv4_quality/chunk_mindex_hourly.log 2>&1
set -u -o pipefail
Q=/home/ubuntu/rv4_quality; OUT=$Q/mindex; RAW=/srv/rv4prod/raw; MAX=${MAX:-120}
LOCK=$Q/.heavy.lock; STOP_S=10; SETTLE_S=60
SEALS=/var/lib/rv4_seal; DRIVE="drive:Recorder v4 raw"
now() { date -u +%FT%TZ; }
case $(date -u +%H) in 00|01|02) exit 0;; esac
exec 8> $Q/.chunk_mindex.lock
flock -n 8 || { echo "$(now) previous run still active; skipped"; exit 0; }
CUTOFF=$(( ($(date +%s) / 86400 + 1) * 86400 - 120 ))
mkdir -p $OUT/.status
status() {                              # $1 outcome, $2 detail: written atomically
  printf '{"tool": "chunk_mindex_hourly.sh", "at_utc": "%s", "outcome": "%s", "detail": "%s"}\n' "$(now)" "$1" "$2" \
    > $OUT/.status/last_run.json.tmp && mv -f $OUT/.status/last_run.json.tmp $OUT/.status/last_run.json
}
fail() { echo "$(now) $*"; status failed "$*"; exit 0; }
cap() {                                 # $1 wanted, $2 least: the RuntimeMaxSec a scope launched now may have
  local l=$(( CUTOFF - $(date +%s) - STOP_S ))
  [ $l -ge $2 ] || return 1
  if [ $1 -le $l ]; then echo $1; else echo $l; fi
}
scoped() {                              # $1 unit, $2 RuntimeMaxSec, $3 CPUQuota %, then the command run as ubuntu
  local u=$1 s=$2 c=$3; shift 3
  sudo -n systemd-run --quiet --scope --unit $u -p MemoryMax=200M -p MemorySwapMax=0 -p CPUQuota=$c% \
    -p RuntimeMaxSec=$s -p TimeoutStopSec=$STOP_S sudo -n -u ubuntu "$@"
}
alive() {                               # $1 unit: running or being stopped (is-active is false while deactivating)
  case $(systemctl show -p ActiveState --value $1 2>/dev/null) in active|activating|deactivating|reloading) return 0;; esac
  return 1
}
PY="nice -n 19 ionice -c3 /usr/bin/python3 -I $Q/chunk_mindex.py"
step() {                                # $1 name, then the chunk_mindex.py arguments: a bookkeeping scope (<= 300 s)
  local n=$1 s; shift
  s=$(cap 300 30) || { echo "$(now) $n not run: too close to the maintenance window"; return 75; }
  scoped rv4-mindex-$n-$(date +%s%N) $s 50 $PY "$@"
}
step ledger ledger $RAW $OUT --seals $SEALS || fail "ledger exit $?"
if ! s=$(cap $(( 900 + SETTLE_S )) $(( 180 + SETTLE_S ))); then
  step defer defer $OUT "maintenance window"; status deferred "maintenance window"; exit 0
fi
s=$(( s - SETTLE_S ))
ID=$(date -u +%Y%m%dT%H%M%S)_$$
U=rv4-mindex-batch-$(date +%s%N)
t=$(date +%s)
scoped $U $s 100 $PY run $RAW $OUT $ID --max $MAX --max-s $(( s + STOP_S + 60 )) --deadline $(( t + s - 60 )) \
  --lock $LOCK --drive "$DRIVE"
rc=$?
k=0; while alive $U.scope && [ $k -lt $(( (STOP_S + 5) * 10 )) ]; do sleep 0.1; k=$((k+1)); done
alive $U.scope && fail "the batch scope $U is still active $(( STOP_S + 5 )) s after its command returned; not settled (the next ledger settles $ID once it is stale)"
res=$(systemctl show -p Result --value $U.scope 2>/dev/null)
case $res in success|"") ;; *) sudo -n systemctl reset-failed $U.scope 2>/dev/null;; esac
if [ $rc = 75 ]; then
  echo "$(now) the heavy lock is busy; deferred"
  step defer defer $OUT "heavy lock busy"; status deferred "heavy lock busy"; exit 0
fi
if [ ! -e $OUT/.ledger/attempts/$ID.json ]; then
  [ $rc = 0 ] && { status done "nothing pending"; exit 0; }
  fail "batch exit $rc ($res) before an attempt was recorded"
fi
step settle settle $OUT $ID --exit $rc --scope-result "${res:-unknown}" || fail "settle exit $? (the next ledger settles $ID)"
case $rc in
  0) status done "attempt $ID" ;;
  3) status bounded "attempt $ID; the deadline was reached" ;;
  *) fail "batch exit $rc ($res)" ;;
esac
exit 0
