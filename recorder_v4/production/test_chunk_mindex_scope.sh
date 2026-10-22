#!/bin/bash
# Harness for the heavy-lock lifetime and the enforced end of chunk_mindex_hourly.sh's batch scope under the REAL
# sudo and systemd (QMS #166 R2, R3), on the box as ubuntu.  The lock is taken by chunk_mindex.hold_heavy_lock (the
# production function) inside the scope.
#   S1  the production runner (paths moved into a sandbox) with a stand-in `run` that takes the lock with
#       hold_heavy_lock, marks its start and sleeps 15 s: the runner shell is SIGKILLed during the batch; the lock
#       stays held (a competing flock -n fails) while the batch scope lives, and is free once the scope is gone;
#   S2  a scope like the runner's with RuntimeMaxSec=3 and TimeoutStopSec=4 whose process holds the lock and ignores
#       SIGTERM: 1.5 s after the SIGTERM the process lives and the lock is still held; the scope ends within 3 + 4 s
#       (+1 s) with Result timeout, and the lock is free;
#   S3  the production `run --lock` while another process holds the lock: exit 75 at once, nothing selected;
#   S4  a child given the lock descriptor (pass_fds, as the batch starts rclone) keeps the lock after its parent is
#       SIGKILLed, and frees it when it ends (QMS #169 r1-R1).
# Run on the box from recorder_v4/production:  bash test_chunk_mindex_scope.sh   (about 40 s)
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
SB=$(mktemp -d); Q=$SB/q; RAW=$SB/raw
mkdir -p $Q $RAW/dev $RAW/second
cat > $Q/chunk_mindex.py <<EOF
import sys, time
from pathlib import Path
sys.path.insert(0, "$HERE")
import chunk_mindex as X
here = Path(__file__).resolve().parent
if sys.argv[1] == "run":
    if X.hold_heavy_lock(sys.argv[sys.argv.index("--lock") + 1]) is None:
        sys.exit(75)
    out, aid = Path(sys.argv[3]), sys.argv[4]
    (out / ".ledger" / "attempts").mkdir(parents=True, exist_ok=True)
    (out / ".ledger" / "attempts" / f"{aid}.json").write_text("{}")
    (here / "batch_cgroup").write_text(open("/proc/self/cgroup").read())     # its own scope, not any rv4-mindex one
    (here / "batch_started").write_text(str(time.time()))
    time.sleep(15)
    (here / "batch_done").write_text(str(time.time()))
sys.exit(0)
EOF
sed -e "s#^Q=/home/ubuntu/rv4_quality; OUT=\$Q/mindex; RAW=/srv/rv4prod/raw#Q=$Q; OUT=\$Q/mindex; RAW=$RAW#" \
    -e "s#^SEALS=/var/lib/rv4_seal; DRIVE=.*#SEALS=$SB/seals; DRIVE=$SB/drive#" -e 's#$(date -u +%H)#12#g' \
    $HERE/chunk_mindex_hourly.sh > $SB/run.sh
grep -q "^Q=$Q;" $SB/run.sh || { echo "sandbox rewrite failed"; exit 1; }
free() { flock -n $Q/.heavy.lock true; }
alive() { case $(systemctl show -p ActiveState --value $1 2>/dev/null) in active|activating|deactivating|reloading) return 0;; esac; return 1; }

echo "S1: the runner shell dies during the batch -> the lock is held until the batch scope is gone"
bash $SB/run.sh > $SB/log 2>&1 & r=$!
k=0; while [ ! -e $Q/batch_started ] && [ $k -lt 300 ]; do sleep 0.1; k=$((k+1)); done
kill -9 $r; wait $r 2>/dev/null
sleep 1
u=$(grep -o 'rv4-mindex-batch-[0-9]*\.scope' $Q/batch_cgroup | head -1)    # this run's scope (a production batch may run too)
held=1; free && held=0
k=0; while [ ! -e $Q/batch_done ] && [ $k -lt 300 ]; do sleep 0.1; k=$((k+1)); done
k=0; while [ -n "$u" ] && alive "$u" && [ $k -lt 100 ]; do sleep 0.1; k=$((k+1)); done
check "after the kill the batch scope ($u) runs and the lock is held" '[ -e $Q/batch_started ] && [ -n "$u" ] && [ $held = 1 ]'
check "once the scope is gone the lock is free" '[ -e $Q/batch_done ] && ! alive "$u" && free'

echo "S2: RuntimeMaxSec=3, TimeoutStopSec=4, SIGTERM ignored -> the lock held until the SIGKILL, Result timeout"
U=rv4-mindextest-$(date +%s%N); t0=$(date +%s.%N)
sudo -n systemd-run --quiet --scope --unit $U -p MemoryMax=200M -p MemorySwapMax=0 -p CPUQuota=50% \
  -p RuntimeMaxSec=3 -p TimeoutStopSec=4 sudo -n -u ubuntu nice -n 19 ionice -c3 /usr/bin/python3 -I -c "
import signal, sys, time
sys.path.insert(0, '$HERE')
import chunk_mindex as X
signal.signal(signal.SIGTERM, signal.SIG_IGN)
assert X.hold_heavy_lock('$Q/.heavy.lock') is not None
time.sleep(60)" > $SB/s2.out 2>&1 &
sleep 4.5
alive=0; alive $U.scope && alive=1
held=1; free && held=0
k=0; while alive $U.scope && [ $k -lt 100 ]; do sleep 0.1; k=$((k+1)); done
t1=$(date +%s.%N); wait 2>/dev/null
res=$(systemctl show -p Result --value $U.scope 2>/dev/null); sudo -n systemctl reset-failed $U.scope 2>/dev/null
el=$(python3 -c "print(round($t1 - $t0, 1))")
check "at 4.5 s (after the SIGTERM) the scope lives and the lock is held" '[ $alive = 1 ] && [ $held = 1 ]' || cat $SB/s2.out
check "the scope ended after $el s, Result $res, the lock free" \
  'python3 -c "import sys; sys.exit(not 6.0 <= $el <= 8.0)" && [ "$res" = timeout ] && free'

echo "S3: the heavy lock held elsewhere -> run --lock exits 75 at once, nothing selected"
( exec 9> $Q/.heavy.lock; flock 9; touch $SB/held; sleep 20 ) & h=$!
k=0; while [ ! -e $SB/held ] && [ $k -lt 100 ]; do sleep 0.1; k=$((k+1)); done
mkdir -p $SB/out2; t0=$(date +%s)
/usr/bin/python3 -I $HERE/chunk_mindex.py run $RAW $SB/out2 s3 --max 1 --max-s 10 --deadline 9e12 --lock $Q/.heavy.lock
rc=$?; t1=$(date +%s); kill $h 2>/dev/null; wait $h 2>/dev/null
check "rc $rc within 3 s, no attempt" '[ $rc = 75 ] && [ $((t1 - t0)) -le 3 ] && [ ! -e $SB/out2/.ledger ]'

echo "S4: a child given the lock descriptor (as rclone is, pass_fds) holds the lock after its parent is SIGKILLed"
/usr/bin/python3 -I -c "
import os, signal, subprocess, sys
sys.path.insert(0, '$HERE')
import chunk_mindex as X
fd = X.hold_heavy_lock('$Q/.heavy.lock')
assert fd is not None
subprocess.Popen(['sleep', '5'], pass_fds=(fd,))
os.kill(os.getpid(), signal.SIGKILL)" 2>/dev/null
sleep 1; held=1; free && held=0
sleep 5
check "held after the parent died (held=$held), free once the child has gone" '[ $held = 1 ] && free'

rm -rf $SB
[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
