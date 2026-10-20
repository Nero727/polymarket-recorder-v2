#!/bin/bash
# Offline harness for segments_hourly.sh, the validation worker (QMS #137 P1, R1, R2, R4; #138 Q138-1, Q138-2): batch
# order and size (attempts), one session-hour per unit, backoff, consecutive deferrals, exit 4, restore yielding (before
# and during a batch, also between two sessions of one hour), the off switch, the maintenance window, disk, live or
# unknown stage scopes, the lock, the gated and bounded sweep, the bounded upload and its retry, stale views, G10=off,
# the lease, log rotation, restore_test.sh's flag, the sweep in its own capped scope (#138r1), and the package copy
# checked against its manifest before a batch (#160r2, case O).  Stubs: python3
# (segments_unit.py: exit codes from a table), sudo (runs the command at the end of a scope line), flock, systemctl,
# df, rclone, nice, timeout.  Run from recorder_v4/production (an LF export):  bash test_segments_hourly.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
SID=1792300000_bbbb0002; SID2=1792310000_cccc0003
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
hr() { date -u -d "$1 hours ago" +%Y%m%d%H; }
setup() {   # setup K... : chunks of the hours K hours ago in session SID
  SB=$(mktemp -d); export SB SID
  mkdir -p $SB/bin $SB/home/rv4_quality/segments $SB/raw/dev/session_$SID
  : > $SB/home/rv4_quality/g10_bound.py; : > $SB/rc.table; : > $SB/py.calls; : > $SB/rclone.calls
  mkdir -p $SB/home/rv4_7b; echo "x = 1" > $SB/home/rv4_7b/raw_replay.py                 # a coherent package copy
  (cd $SB/home/rv4_7b && sha256sum -b raw_replay.py > SHA256SUMS)
  for k in "$@"; do : > $SB/raw/dev/session_$SID/pm_${SID}_$(hr $k)_001.jsonl.gz; done
  cat > $SB/bin/python3 <<'EOF'
#!/bin/bash
shift; shift                                             # -I and the script path
if [ "$1" = sweep ]; then echo "sweep $*" >> $SB/py.calls; [ -z "${SWEEP_OUT:-}" ] || echo "$SWEEP_OUT"; exit ${SWEEP_RC:-0}; fi
h=$2; out=$3; s=""
while [ $# -gt 0 ]; do [ "$1" = --session ] && s=$2; shift; done
echo "unit $h $s" >> $SB/py.calls
rc=$(awk -v h=$h '$1 == h {print $2}' $SB/rc.table); rc=${rc:-0}
[ "$rc" != 0 ] || { mkdir -p $out/$s; echo '{}' > $out/$s/segments_${s#session_}_$h.json; }
[ -z "${WANT_AFTER:-}" ] || echo 1 > $SB/home/rv4_quality/.heavy.want
[ -z "${OFF_AFTER:-}" ] || : > $SB/home/rv4_quality/.worker_off
exit $rc
EOF
  cat > $SB/bin/sudo <<'EOF'
#!/bin/bash
echo "sudo $*" >> $SB/sudo.calls
while [ $# -gt 0 ] && [ "$1" != python3 ]; do shift; done
[ $# -gt 0 ] || exit 0
exec "$@"
EOF
  printf '#!/bin/bash\nexit ${FLOCK_RC:-0}\n' > $SB/bin/flock
  printf '#!/bin/bash\n[ -z "${LIVE:-}" ] || echo "$LIVE"\nexit ${SCOPE_RC:-0}\n' > $SB/bin/systemctl
  printf '#!/bin/bash\necho Avail\necho ${FREE:-100000000000}\n' > $SB/bin/df
  printf '#!/bin/bash\necho "$*" >> $SB/rclone.calls\nexit ${RCLONE_RC:-0}\n' > $SB/bin/rclone
  printf '#!/bin/bash\nshift 2\nexec "$@"\n' > $SB/bin/nice
  printf '#!/bin/bash\nshift\nexec "$@"\n' > $SB/bin/timeout
  chmod +x $SB/bin/*
  sed -e "s#/home/ubuntu#$SB/home#g" -e "s#/srv/rv4prod/raw/dev#$SB/raw/dev#g" -e "s#/var/lib/rv4_seal/dev#$SB/seal#g" \
      -e "s#/usr/bin/python3#python3#g" -e 's#case $(date -u +%H) in#case ${FAKE_H:-$(date -u +%H)} in#' \
      $HERE/segments_hourly.sh > $SB/run.sh
}
go() { PATH=$SB/bin:$PATH bash $SB/run.sh > $SB/out.txt 2>&1; }
units() { grep '^unit' $SB/py.calls | awk '{print $2}' | tr '\n' ' ' | sed 's/ $//'; }
items() { grep '^unit' $SB/py.calls | awk '{print $2 ":" $3}' | tr '\n' ' ' | sed 's/ $//'; }
Q() { echo $SB/home/rv4_quality; }
H6=$(hr 6); H5=$(hr 5); H4=$(hr 4); H3=$(hr 3)

echo "A: oldest first, at most MAX_UNITS attempts per batch, one upload"
setup 7 6 5 4 3 2; FAKE_H=12 go
check "units 7 6 5 (3 of the pending hours)" '[ "$(units)" = "$(hr 7) $H6 $H5" ]'
check "the sweep ran first, bounded and gated" 'head -1 $SB/py.calls | grep -q -- "^sweep .*--seals $SB/seal --since 20261016 --max 48 --deadline [0-9]* --want $(Q)/.heavy.want --off $(Q)/.worker_off"'
check "the sweep runs in its own capped scope" 'grep -q -- "systemd-run --quiet --scope --unit rv4-sweep-[0-9]*-[0-9]* -p MemoryMax=200M -p MemorySwapMax=0 -p CPUQuota=50% -p RuntimeMaxSec=300 sudo -n -u ubuntu" $SB/sudo.calls'
check "one upload; --g10 and --session passed" '[ $(wc -l < $SB/rclone.calls) = 1 ] && [ "$(items | cut -d" " -f1)" = "$(hr 7):session_$SID" ]'
rm -rf $SB

echo "B: a deferred session-hour backs off; the others get their turn; every attempt counts"
setup 6 5 4 3; echo "$H6 3" > $SB/rc.table; FAKE_H=12 go
check "6 (deferred) then 5 4 -- three attempts" '[ "$(units)" = "$H6 $H5 $H4" ] && [ -e $(Q)/segments/.backoff/${H6}_$SID ]'
: > $SB/py.calls; echo "$H6 0" > $SB/rc.table; FAKE_H=12 go
check "within the backoff the hour is skipped" '[ "$(units)" = "$H3" ]'
rm -rf $SB

echo "C: two consecutive deferrals end the batch"
setup 6 5 4; printf '%s 3\n%s 3\n' $H6 $H5 > $SB/rc.table; FAKE_H=12 go
check "6 5 tried, 4 not, no upload" '[ "$(units)" = "$H6 $H5" ] && [ ! -s $SB/rclone.calls ]'
rm -rf $SB

echo "D: exit 4 (a stage not confirmed gone) ends the batch at once"
setup 6 5; echo "$H6 4" > $SB/rc.table; FAKE_H=12 go
check "only 6" '[ "$(units)" = "$H6" ]'
rm -rf $SB

echo "E: a waiting restore: the worker yields before the lock"
setup 6; echo 1 > $(Q)/.heavy.want; FAKE_H=12 go
check "no unit, no sweep, logged" '[ ! -s $SB/py.calls ] && grep -q "restore is waiting" $SB/out.txt'
touch -d "4 hours ago" $(Q)/.heavy.want; FAKE_H=12 go
check "a stale flag (> 3 h) is ignored" '[ "$(units)" = "$H6" ]'
rm -rf $SB

echo "F: a restore arriving during the batch: no further unit, also not a second session of the same hour"
setup 6 5; mkdir -p $SB/raw/dev/session_$SID2; : > $SB/raw/dev/session_$SID2/pm_${SID2}_${H6}_001.jsonl.gz
WANT_AFTER=1 FAKE_H=12 go
check "only the first session-hour, then yielded" '[ "$(items)" = "$H6:session_$SID" ] && grep -q "the batch yields" $SB/out.txt'
rm -rf $SB

echo "G: the maintenance window, low disk, live or unknown scopes, the lock, the off switch"
setup 6; FAKE_H=01 go; check "01 UTC: nothing" '[ ! -s $SB/py.calls ]'
FREE=1000 FAKE_H=12 go; check "low disk: no sweep, no unit" '[ ! -s $SB/py.calls ] && grep -q "below 6.5 GB" $SB/out.txt'
LIVE="rv4-g10-x.scope loaded active running" FAKE_H=12 go; check "a live stage scope: nothing" '[ ! -s $SB/py.calls ]'
SCOPE_RC=1 FAKE_H=12 go; check "a failed scope query: nothing" '[ ! -s $SB/py.calls ]'
FLOCK_RC=1 FAKE_H=12 go; check "the lock is held: nothing" '[ ! -s $SB/py.calls ] && grep -q skipped $SB/out.txt'
: > $(Q)/.worker_off; FAKE_H=12 go; check "switched off: nothing" '[ ! -s $SB/py.calls ] && grep -q "switched off" $SB/out.txt'
rm -f $(Q)/.worker_off
rm -rf $SB
setup 6 5; OFF_AFTER=1 FAKE_H=12 go
check "switched off during the batch: no further unit" '[ "$(units)" = "$H6" ]'
rm -rf $SB

echo "H: the sweep's records are uploaded; nothing new uploads nothing; a failed upload is retried"
setup; SWEEP_OUT="aged out session_$SID 2026101500" FAKE_H=12 go
check "swept: one upload" '[ $(wc -l < $SB/rclone.calls) = 1 ]'
: > $SB/rclone.calls; FAKE_H=12 go; check "nothing new: no upload" '[ ! -s $SB/rclone.calls ]'
SWEEP_OUT="aged out x" RCLONE_RC=1 FAKE_H=12 go; check "failure flagged" '[ -e $(Q)/segments/.upload_failed ]'
: > $SB/rclone.calls; FAKE_H=12 go
check "retried and cleared" '[ $(wc -l < $SB/rclone.calls) = 1 ] && [ ! -e $(Q)/segments/.upload_failed ]'
rm -rf $SB

echo "I: a stale view is removed, a recent one kept; G10=off passes no --g10"
setup 6; mkdir -p $(Q)/segments/segview_old $(Q)/segments/segview_new; touch -d "4 hours ago" $(Q)/segments/segview_old
G10=off FAKE_H=12 go
check "old view removed, new kept" '[ ! -e $(Q)/segments/segview_old ] && [ -e $(Q)/segments/segview_new ]'
check "no --g10" '! grep -q -- "--g10" $SB/py.calls'
rm -rf $SB

echo "J: the lease: no new unit once the batch is older than LEASE_S; the log rotates once at 20 MB"
setup 6; sed -i 's/^LEASE_S=2400;/LEASE_S=0;/' $SB/run.sh; FAKE_H=12 go
check "lease over: no unit" '[ -z "$(units)" ]'
truncate -s 20000001 $(Q)/segments_hourly.log; FAKE_H=12 go
check "rotated to .1" '[ -e $(Q)/segments_hourly.log.1 ] && [ ! -e $(Q)/segments_hourly.log ]'
rm -rf $SB

echo "K: restore_test.sh announces itself while it waits for the lock and always clears its own flag"
setup
printf '#!/bin/bash\n[ -e %s/.heavy.want ] && echo present > %s/want_seen\nexit ${FLOCK_RC:-0}\n' "$(Q)" "$SB" > $SB/bin/flock
printf '#!/bin/bash\necho %s/restore/restore_x.json\nexit 0\n' "$(Q)" > $SB/bin/python3
sed -e "s#/home/ubuntu#$SB/home#g" -e "s#/usr/bin/python3#python3#g" $HERE/restore_test.sh > $SB/restore.sh
PATH=$SB/bin:$PATH bash $SB/restore.sh day:20261015 > $SB/r.txt 2>&1
check "flag present while waiting, gone after" '[ -e $SB/want_seen ] && [ ! -e $(Q)/.heavy.want ]'
rm -f $SB/want_seen; FLOCK_RC=1 PATH=$SB/bin:$PATH bash $SB/restore.sh day:20261015 > $SB/r.txt 2>&1
check "lock timeout: flag cleared by the trap" '[ -e $SB/want_seen ] && [ ! -e $(Q)/.heavy.want ]'
printf '#!/bin/bash\necho 999999 > %s/.heavy.want\nexit 0\n' "$(Q)" > $SB/bin/flock      # a second restore came
PATH=$SB/bin:$PATH bash $SB/restore.sh day:20261015 > $SB/r.txt 2>&1
check "another restore's newer flag is left in place" '[ "$(cat $(Q)/.heavy.want)" = 999999 ]'
rm -rf $SB

echo "M: the sweep's lines reach the log; a failed or killed sweep is logged and the batch goes on"
setup 6; SWEEP_OUT="aged out session_$SID 2026101500" FAKE_H=12 go
check "its line is in the log" 'grep -q "^aged out session_$SID 2026101500" $SB/out.txt'
SWEEP_RC=137 FAKE_H=12 go
check "failure logged, the unit still runs" 'grep -q "sweep failed or stopped by its scope limits (exit 137" $SB/out.txt && [ "$(units)" = "$H6" ]'
LIVE="rv4-sweep-1-2.scope loaded active running" FAKE_H=12 go
check "a live sweep scope blocks the batch like a stage scope" 'grep -q "stage scope still runs" $SB/out.txt'
rm -rf $SB

echo "L: two sessions with chunks in one hour are two separate units"
setup 6; mkdir -p $SB/raw/dev/session_$SID2; : > $SB/raw/dev/session_$SID2/pm_${SID2}_${H6}_001.jsonl.gz
FAKE_H=12 go
check "6:SID then 6:SID2" '[ "$(items)" = "$H6:session_$SID $H6:session_$SID2" ]'
rm -rf $SB

echo "N: a large session directory: the hour check must not depend on a pipe (SIGPIPE under pipefail)"
setup 6
for i in $(seq 1 4000); do printf 'zz_%s_2026010100_%03d.jsonl.gz\n' $i 1; done | (cd $SB/raw/dev/session_$SID && xargs touch)
: > $SB/raw/dev/session_$SID/aa_${SID}_${H6}_001.jsonl.gz                          # sorts first: grep exits early
ok=1; for i in 1 2 3 4 5; do : > $SB/py.calls; rm -rf $(Q)/segments/session_$SID $(Q)/segments/.backoff; FAKE_H=12 go
  [ "$(units)" = "$H6" ] || ok=0; done
check "the hour with chunks is found on every one of 5 runs" '[ $ok = 1 ]'
rm -rf $SB

echo "O: the package copy does not match its manifest -> no batch, a record; matching again -> the batch runs (#160r2)"
setup 6; echo "x = 2" > $SB/home/rv4_7b/raw_replay.py; FAKE_H=12 go
check "a changed file: no sweep, no unit, the record" '[ ! -s $SB/py.calls ] && grep -q "does not match its manifest" $SB/out.txt'
rm -f $SB/home/rv4_7b/SHA256SUMS; FAKE_H=12 go
check "a missing manifest: no sweep, no unit" '[ ! -s $SB/py.calls ]'
(cd $SB/home/rv4_7b && sha256sum -b raw_replay.py > SHA256SUMS); FAKE_H=12 go
check "coherent again: the sweep and the unit run" 'grep -q "^sweep" $SB/py.calls && [ "$(units)" = "$H6" ]'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
