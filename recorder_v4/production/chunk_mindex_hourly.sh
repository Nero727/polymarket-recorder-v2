#!/bin/bash
# Hourly m-index (chunk_mindex.py; DESIGN_RESEARCH_READY.md H1 plan r5 section 3 with the r2 R4 runner ledger; QMS
# #165r5, #166): every finalized pm (dev) and pmb (second) chunk the box lists gets a ledger record and, before the raw
# sync deletes a dev chunk (24 h after its day is sealed) or stage 3 compacts a pmb chunk (about 29 h), its exact
# min/max m.  Read-only on the raw tree.
#   - Silent in the nightly maintenance window (00:00-02:59 UTC), like the worker; a batch ends before 23:57.
#   - Every step runs in its own capped scope: 200 MiB, no swap, half a core, nice 19, ionice idle.
#   - 1 `ledger`: new chunks pending; disagreements with the published entries recovered; stale attempts settled.
#   - 2 The heavy lock.  While it waits (at most WAIT s) the run holds $Q/.heavy.want with its PID, unless another
#     flag is there (the restore's): the worker then starts no new unit (the restore protocol, QMS #137 R2), and the
#     run removes only its own flag.  Not obtained: `defer` (each pending record counts it), and the run ends.
#   - 3 `select` (at most MAX chunks, an attempt record in each), then `batch` under the heavy lock (a budget of at
#     most 840 s, RuntimeMaxSec budget + 60 s); the lock is released; `settle` records every chunk's outcome with the
#     batch's exit code and the scope's Result (oom-kill, timeout).
#   - The run's outcome goes to this log and to mindex/.status/last_run.json (atomic); the ledger summary is
#     mindex/.status/ledger.json.
# cron (ubuntu): 47 * * * * /home/ubuntu/rv4_quality/chunk_mindex_hourly.sh >> /home/ubuntu/rv4_quality/chunk_mindex_hourly.log 2>&1
set -u -o pipefail
Q=/home/ubuntu/rv4_quality; OUT=$Q/mindex; RAW=/srv/rv4prod/raw; MAX=${MAX:-60}; WAIT=${WAIT:-3000}
WANT=$Q/.heavy.want
now() { date -u +%FT%TZ; }
case $(date -u +%H) in 00|01|02) exit 0;; esac
exec 8> $Q/.chunk_mindex.lock
flock -n 8 || { echo "$(now) previous run still active; skipped"; exit 0; }
mkdir -p $OUT/.status
status() {                              # $1 outcome, $2 detail: written atomically
  printf '{"tool": "chunk_mindex_hourly.sh", "at_utc": "%s", "outcome": "%s", "detail": "%s"}\n' "$(now)" "$1" "$2" \
    > $OUT/.status/last_run.json.tmp && mv -f $OUT/.status/last_run.json.tmp $OUT/.status/last_run.json
}
scoped() {                              # $1 unit, $2 RuntimeMaxSec, then the chunk_mindex.py arguments
  local u=$1 s=$2; shift 2
  sudo -n systemd-run --quiet --scope --unit $u -p MemoryMax=200M -p MemorySwapMax=0 -p CPUQuota=50% \
    -p RuntimeMaxSec=$s sudo -n -u ubuntu nice -n 19 ionice -c3 /usr/bin/python3 -I $Q/chunk_mindex.py "$@"
}
step() { local n=$1; shift; scoped rv4-mindex-$n-$(date +%s%N) 300 "$@"; }
fail() { echo "$(now) $*"; status failed "$*"; exit 0; }
step ledger ledger $RAW $OUT || fail "ledger exit $?"
mine=0
unwant() { [ $mine = 1 ] && [ "$(cat $WANT 2>/dev/null)" = "$$" ] && rm -f $WANT; mine=0; return 0; }
trap unwant EXIT
( set -C; echo $$ > $WANT ) 2>/dev/null && mine=1
exec 9> $Q/.heavy.lock
if ! flock -w $WAIT 9; then
  unwant; echo "$(now) the heavy lock was not obtained in $WAIT s; deferred"
  step defer defer $OUT "heavy lock busy for $WAIT s" || fail "defer exit $?"
  status deferred "heavy lock busy for $WAIT s"; exit 0
fi
unwant
case $(date -u +%H) in 00|01|02) step defer defer $OUT "maintenance window"; status deferred "maintenance window"; exit 0;; esac
t=$(date +%s); budget=$(( (t / 86400 + 1) * 86400 - 180 - t )); [ $budget -gt 840 ] && budget=840
if [ $budget -lt 120 ]; then step defer defer $OUT "maintenance window"; status deferred "maintenance window"; exit 0; fi
ID=$(date -u +%Y%m%dT%H%M%S)_$$
n=$(step select select $OUT --id $ID --max $MAX --max-s $(( budget + 300 ))) || fail "select exit $?"
[ "$n" = 0 ] && { status done "nothing pending"; exit 0; }
U=rv4-mindex-batch-$(date +%s%N)
scoped $U $(( budget + 60 )) batch $RAW $OUT $ID --deadline $(( $(date +%s) + budget ))
rc=$?
exec 9>&-                               # the heavy lock is released before the bookkeeping
res=$(systemctl show -p Result --value $U.scope 2>/dev/null)
case $res in success|"") ;; *) sudo -n systemctl reset-failed $U.scope 2>/dev/null;; esac
step settle settle $OUT $ID --exit $rc --scope-result "${res:-unknown}" || fail "settle exit $? (the next ledger settles $ID)"
case $rc in
  0) status done "$n selected" ;;
  3) status bounded "$n selected; the deadline was reached" ;;
  *) fail "batch exit $rc ($res)" ;;
esac
exit 0
