#!/bin/bash
# The worker -> package upgrade handoff (QMS #160r2 RC1), on Linux with the real flock and setsid, in one sandbox:
# the real old worker (OLD_FILE) and new worker (segments_hourly.sh here), install_worker_pkgcheck.sh and
# install_pkg_lean.sh, the package with the three files at their old versions (OLD_DIR).  The workers' external
# commands are stubbed (python3 records every stage call with the package state it saw: coherent or MIXED; sudo,
# systemctl, df, rclone, nice, timeout as in test_segments_hourly.sh).  The flock wrapper can pause the OLD worker
# immediately before its lock attempt (flock -n 9).  install and cp stubs inject the package installer's failures.
#   1  the old worker starts and pauses before its lock attempt;
#   2  the worker is upgraded (install_worker_pkgcheck.sh);
#   3  the package install, with an injection that would leave a mixed copy (both supervised processes killed
#      between replacements), while the old invocation stays paused: (a) the process scan fails with no output and
#      a nonzero exit; (b) the scan reports itself incomplete; (d-f) the ACTUAL scanner, with an OS error injected
#      at the old invocation's /proc entries -- EACCES on listing its descriptors, EIO on reading their links, EPERM
#      on the stat of its worker descriptor, each with the follow-up lookups (stat of /proc/PID, lstat of the
#      descriptor) failing the same way -- reports INCOMPLETE, exit 2 (#160r4); (g) real ENOENTs (a pid and a
#      descriptor that do not exist, added to the listings) are skipped as gone, and the old invocation is still
#      found; (c) the real root scan finds the old invocation.  Each is a STOP before any change (#160r3, #160r4);
#   4  the old invocation is released: its batch runs only on the coherent old copy;
#   5  with no old invocation left, the package install with every restore failing leaves a mixed copy: the new
#      worker refuses it (no stage); --rescue restores; the new worker runs again on the coherent copy;
#   6  the package install completes; the new worker runs on the coherent new copy.
# Never at any step: a stage call that saw a MIXED copy.
# Run on the box:  OLD_DIR=<the three old package files> OLD_FILE=<the old segments_hourly.sh> bash test_upgrade_handoff.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
PKG=$HERE/../package
FILES="raw_replay.py test_recorder_v4.py SHA256SUMS"
: "${OLD_DIR:?}" "${OLD_FILE:?}"
REAL_FLOCK=$(command -v flock); REAL_PY=$(command -v python3); REAL_CP=$(command -v cp); REAL_INSTALL=$(command -v install)
export REAL_FLOCK REAL_PY REAL_CP REAL_INSTALL
SID=1792300000_bbbb0002
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
hr() { date -u -d "$1 hours ago" +%Y%m%d%H; }
SB=$(mktemp -d); export SB
Q=$SB/home/rv4_quality; P=$SB/home/rv4_7b; R=$SB/home/rv4prod_records
IW=$SB/home/rv4_worker_pkgcheck_incoming; IP=$SB/home/rv4_pkg_lean_incoming
mkdir -p $SB/bin $Q/segments $P $R $IW $IP $SB/varlib $SB/raw/dev/session_$SID $SB/seal
(cd $PKG && for f in $(cut -d'*' -f2 SHA256SUMS); do mkdir -p $P/$(dirname $f); cp $f $P/$f; done)
for f in $FILES; do cp $OLD_DIR/$f $P/$f; cp $PKG/$f $IP/$f; done
for k in 12 11 10 9 8 7 6 5 4 3 2; do : > $SB/raw/dev/session_$SID/pm_${SID}_$(hr $k)_001.jsonl.gz; done
: > $Q/g10_bound.py; : > $SB/py.calls
paths=(-e "s#/home/ubuntu#$SB/home#g" -e "s#/var/lib/rv4_auxwatch#$SB/varlib#g" -e "s#/srv/rv4prod/raw/dev#$SB/raw/dev#g"
       -e "s#/var/lib/rv4_seal/dev#$SB/seal#g" -e "s#mkdir -m 700#mkdir#")
wpaths=("${paths[@]}" -e "s#/usr/bin/python3#python3#g"                     # the workers only: their stages reach the stub
        -e 's#case $(date -u +%H) in#case ${FAKE_H:-$(date -u +%H)} in#')
sed "${wpaths[@]}" $OLD_FILE > $Q/segments_hourly.sh; chmod 755 $Q/segments_hourly.sh         # the old worker, installed
sed "${wpaths[@]}" $HERE/segments_hourly.sh > $IW/segments_hourly.sh                          # the new worker, incoming
OLDW=$(sha256sum $Q/segments_hourly.sh | cut -c1-64); NEWW=$(sha256sum $IW/segments_hourly.sh | cut -c1-64)
sed "${paths[@]}" -e "s#^OLD=[0-9a-f]\{64\}#OLD=$OLDW#" -e "s#^NEW=[0-9a-f]\{64\}#NEW=$NEWW#" \
    $HERE/install_worker_pkgcheck.sh > $IW/install_worker_pkgcheck.sh
sed "${paths[@]}" -e "s#^WORKER=[0-9a-f]\{64\}#WORKER=$NEWW#" -e "s#^DRAIN_S=[0-9]*#DRAIN_S=4#" \
    $HERE/install_pkg_lean.sh > $IP/install_pkg_lean.sh
$REAL_PY - $IP/install_pkg_lean.sh $OLD_DIR $IP <<'EOF'
import sys, re, hashlib, pathlib
p, old_dir, new_dir = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2]), pathlib.Path(sys.argv[3])
s = p.read_text()
for fn, d in (("old() { case", old_dir), ("new() { case", new_dir)):
    i = s.index(fn); j = s.index("esac; }", i); blk = s[i:j]
    for f in ("raw_replay.py", "test_recorder_v4.py", "SHA256SUMS"):
        h = hashlib.sha256((d / f).read_bytes()).hexdigest()
        blk = re.sub(rf"(  {re.escape(f)}\) echo )[0-9a-f]{{64}};;", rf"\g<1>{h};;", blk)
    s = s[:i] + blk + s[j:]
p.write_text(s)
EOF
cat > $SB/bin/python3 <<'EOF'
#!/bin/bash
if [[ "$*" == *segments_unit.py* ]]; then                     # a worker stage: record the package state it sees
  st=MIXED; (cd $SB/home/rv4_7b && sha256sum -c --quiet --strict SHA256SUMS) > /dev/null 2>&1 && st=coherent
  shift; shift
  if [ "$1" = sweep ]; then echo "sweep pkg=$st" >> $SB/py.calls; exit 0; fi
  h=$2; out=$3; s=""; while [ $# -gt 0 ]; do [ "$1" = --session ] && s=$2; shift; done
  echo "unit $h $s pkg=$st" >> $SB/py.calls
  mkdir -p $out/$s; echo '{}' > $out/$s/segments_${s#session_}_$h.json; exit 0
fi
exec $REAL_PY "$@"
EOF
cat > $SB/bin/sudo <<'EOF'
#!/bin/bash
if [[ "$*" == *systemd-run* ]]; then while [ $# -gt 0 ] && [ "$1" != python3 ]; do shift; done; [ $# -gt 0 ] || exit 0; fi
[ "${1:-}" = -n ] && shift
if [ "$1" = /usr/bin/python3 ] && [ "$2" = -I ] && [ "$3" = - ]; then          # the installer's process scan
  [ -e $SB/scan_fails ] && { cat > /dev/null; exit 1; }                         # no output, nonzero
  [ -e $SB/scan_incomplete ] && { cat > /dev/null; echo "INCOMPLETE /proc/1/fd: simulated"; exit 2; }
  if [ -e $SB/scan_inject ]; then                      # the actual scanner, as root, after an OS-error injection preamble
    { cat $SB/inject.py; cat; } | /usr/bin/sudo -n "$@"; exit $?
  fi
  exec /usr/bin/sudo -n "$@"                                                    # the real scan, as root
fi
exec "$@"
EOF
cat > $SB/bin/flock <<'EOF'
#!/bin/bash
if [ -e $SB/pause_old ] && [ "$1" = -n ] && [ "$2" = 9 ]; then        # the old worker, right before its lock attempt
  echo $PPID > $SB/old_pid; touch $SB/old_at_lock; while [ -e $SB/pause_old ]; do sleep 0.1; done
fi
exec $REAL_FLOCK "$@"
EOF
cat > $SB/bin/install <<'EOF'
#!/bin/bash
if [[ "$*" == *.test_recorder_v4.py.new* ]]; then
  sup=$(ps -o ppid= -p $PPID | tr -d ' ')
  if [ -e $SB/kill_both ]; then kill -9 $PPID $sup; exit 1; fi
  if [ -e $SB/kill_between ]; then kill -9 $PPID; exit 1; fi
fi
exec $REAL_INSTALL "$@"
EOF
cat > $SB/bin/cp <<'EOF'
#!/bin/bash
if [ -e $SB/restore_fails ] && [[ "$*" == *.restore* ]]; then exit 1; fi
exec $REAL_CP "$@"
EOF
printf '#!/bin/bash\nwhile [[ "$1" == --* ]]; do shift; done\nexec "$@"\n' > $SB/bin/setpriv
printf '#!/bin/bash\nexit 0\n' > $SB/bin/systemctl
printf '#!/bin/bash\necho Avail\necho 100000000000\n' > $SB/bin/df
printf '#!/bin/bash\nexit 0\n' > $SB/bin/rclone
printf '#!/bin/bash\nshift 2\nexec "$@"\n' > $SB/bin/nice
printf '#!/bin/bash\nshift\nexec "$@"\n' > $SB/bin/timeout
chmod +x $SB/bin/*
export PATH=$SB/bin:$PATH FAKE_H=12
worker() { bash $Q/segments_hourly.sh >> $SB/worker.log 2>&1; }
pkg() { bash $IP/install_pkg_lean.sh "$@" > $SB/pkg_out.txt 2>&1; echo $?; }
olds() { for f in $FILES; do cmp -s $OLD_DIR/$f $P/$f || return 1; done; (cd $P && sha256sum -c --quiet SHA256SUMS); }
news() { for f in $FILES; do cmp -s $IP/$f $P/$f || return 1; done; (cd $P && sha256sum -c --quiet SHA256SUMS); }
LP=$R/install_pkg_lean
cat > $SB/inject.tmpl <<'EOF'
import errno as _e, os as _os
_MODE, _PID = "@MODE@", "@PID@"
_listdir, _readlink, _stat, _lstat = _os.listdir, _os.readlink, _os.stat, _os.lstat
_mine = "/proc/" + _PID + "/fd"
_ERR = {"listdir_eacces": _e.EACCES, "readlink_eio": _e.EIO, "stat_eperm": _e.EPERM}.get(_MODE)
def _probe(p):        # the follow-up lookups a disappearance probe would make fail with the same error (#160r4)
    return _ERR is not None and (p == "/proc/" + _PID or p.startswith(_mine + "/"))
def _raise(code, p):
    raise OSError(code, _os.strerror(code), p)
def listdir(p="."):
    if p == _mine and _MODE == "listdir_eacces":
        _raise(_e.EACCES, p)
    out = _listdir(p)
    if _MODE == "gone" and p == "/proc":
        out = out + ["999999999"]                 # no such process: listing its descriptors gives a real ENOENT
    if _MODE == "gone" and p == _mine:
        out = out + ["99999"]                     # no such descriptor: reading its link gives a real ENOENT
    return out
def readlink(p, *a, **k):
    if _MODE == "readlink_eio" and p.startswith(_mine + "/"):
        _raise(_e.EIO, p)
    return _readlink(p, *a, **k)
def stat(p, *a, **k):
    if (_MODE == "stat_eperm" and p.startswith(_mine + "/")) or _probe(p):
        _raise(_ERR or _e.EPERM, p)
    return _stat(p, *a, **k)
def lstat(p, *a, **k):
    if _probe(p):
        _raise(_ERR, p)
    return _lstat(p, *a, **k)
_os.listdir, _os.readlink, _os.stat, _os.lstat = listdir, readlink, stat, lstat
EOF
injected() {   # $1 mode: run the package install with the actual scanner under that injection
  sed -e "s/@MODE@/$1/" -e "s/@PID@/$(cat $SB/old_pid)/" $SB/inject.tmpl > $SB/inject.py
  touch $SB/scan_inject; rc=$(pkg); rm -f $SB/scan_inject
}
stopped_before() { [ "$rc" = 1 ] && [ ! -e $LP/mutated ] && [ -e $LP/unchanged.ok ] && olds; }

echo "1: the old worker starts and pauses right before its lock attempt"
touch $SB/pause_old; ( bash $Q/segments_hourly.sh > $SB/old_worker.log 2>&1; echo $? > $SB/old_rc ) &
while [ ! -e $SB/old_at_lock ]; do sleep 0.1; done
check "paused at flock -n 9, no stage yet" '[ ! -s $SB/py.calls ]'

echo "2: the worker is upgraded"
bash $IW/install_worker_pkgcheck.sh > $SB/w_out.txt 2>&1; rc=$?
check "exit 0; the installed worker is the new one" '[ "$rc" = 0 ] && cmp -s $IW/segments_hourly.sh $Q/segments_hourly.sh'

echo "3a: a failed scan (no output, exit 1) with the old invocation alive -> STOP before any change"
touch $SB/kill_both $SB/scan_fails; rc=$(pkg); rm -f $SB/scan_fails
check "exit 1, the scan named as incomplete, unchanged.ok, no mutation, the old coherent copy" \
  '[ "$rc" = 1 ] && grep -q "the process scan did not complete (exit 1)" $LP/stopped.txt && [ ! -e $LP/mutated ] && [ -e $LP/unchanged.ok ] && olds'
echo "3b: an incomplete scan (exit 2) with the old invocation alive -> STOP before any change"
touch $SB/scan_incomplete; rc=$(pkg); rm -f $SB/scan_incomplete
check "exit 1, the scan named as incomplete, unchanged.ok, no mutation, the old coherent copy" \
  '[ "$rc" = 1 ] && grep -q "the process scan did not complete (exit 2)" $LP/stopped.txt && [ ! -e $LP/mutated ] && [ -e $LP/unchanged.ok ] && olds'
echo "3d: the actual scanner, EACCES on listing the old invocation's descriptors -> INCOMPLETE, exit 2, STOP"
injected listdir_eacces
check "STOP before any change; the scan exit 2 with the old invocation's descriptor directory INCOMPLETE" \
  'stopped_before && grep -q "the process scan did not complete (exit 2)" $LP/stopped.txt && grep -q "INCOMPLETE /proc/$(cat $SB/old_pid)/fd: \[Errno 13\]" $LP/stopped.txt'
echo "3e: the actual scanner, EIO on reading the old invocation's descriptor links -> INCOMPLETE, exit 2, STOP"
injected readlink_eio
check "STOP before any change; the scan exit 2 with its descriptors INCOMPLETE (EIO)" \
  'stopped_before && grep -q "the process scan did not complete (exit 2)" $LP/stopped.txt && grep -q "INCOMPLETE /proc/$(cat $SB/old_pid)/fd/[0-9]*: \[Errno 5\]" $LP/stopped.txt'
echo "3f: the actual scanner, EPERM on the stat of the old worker descriptor -> INCOMPLETE, exit 2, STOP"
injected stat_eperm
check "STOP before any change; the scan exit 2 with that descriptor INCOMPLETE (EPERM)" \
  'stopped_before && grep -q "the process scan did not complete (exit 2)" $LP/stopped.txt && grep -q "INCOMPLETE /proc/$(cat $SB/old_pid)/fd/[0-9]*: \[Errno 1\]" $LP/stopped.txt'
echo "3g: real ENOENTs (a gone pid, a gone descriptor) are skipped; the old invocation is still found -> STOP"
injected gone
check "STOP before any change; the scan completed (no INCOMPLETE) and named the old invocation" \
  'stopped_before && grep -q "older worker invocations still run: /proc/$(cat $SB/old_pid)/fd/" $LP/stopped.txt && ! grep -q "did not complete\|INCOMPLETE" $LP/stopped.txt'
echo "3c: the real root scan -> it finds the old invocation, drains, STOPs before any change"
rc=$(pkg); rm -f $SB/kill_both
check "exit 1, older worker invocations named, no change recorded, unchanged.ok, the old coherent copy" \
  '[ "$rc" = 1 ] && grep -q "older worker invocations still run" $LP/stopped.txt && [ ! -e $LP/mutated ] && [ -e $LP/unchanged.ok ] && olds'
check "the old invocation is still paused, before its lock attempt" '[ -e $SB/old_at_lock ] && [ ! -e $SB/old_rc ]'

echo "4: the old invocation is released -> its batch sees only the coherent old copy"
rm -f $SB/pause_old; wait
check "it ran its batch (sweep and units), every stage on a coherent copy" \
  'grep -q "^sweep pkg=coherent" $SB/py.calls && grep -q "^unit .* pkg=coherent" $SB/py.calls && ! grep -q MIXED $SB/py.calls'

echo "5: no old invocation left; every restore fails -> a mixed copy; the new worker refuses it; --rescue; it runs again"
touch $SB/kill_between $SB/restore_fails; rc=$(pkg); rm -f $SB/kill_between
check "exit 1, RESTORE INCOMPLETE, a mixed copy left" '[ "$rc" = 1 ] && grep -q "RESTORE INCOMPLETE" $SB/pkg_out.txt && ! (cd $P && sha256sum -c --quiet SHA256SUMS 2>/dev/null)'
n=$(wc -l < $SB/py.calls); worker
check "the new worker refuses: no stage, its record" '[ "$(wc -l < $SB/py.calls)" = "$n" ] && grep -q "does not match its manifest" $SB/worker.log'
rm -f $SB/restore_fails; rc=$(pkg --rescue)
check "--rescue restores and verifies" '[ "$rc" = 0 ] && olds && [ -e $LP/restored.ok ]'
worker
check "the new worker runs again, on the coherent copy" '[ "$(wc -l < $SB/py.calls)" -gt "$n" ] && ! grep -q MIXED $SB/py.calls'

echo "6: the package install completes; the new worker runs on the new copy"
rc=$(pkg)
check "exit 0, done, the new files" '[ "$rc" = 0 ] && [ -e $LP/done ] && news'
n=$(wc -l < $SB/py.calls); worker
check "the new worker runs on the coherent new copy" '[ "$(wc -l < $SB/py.calls)" -gt "$n" ] && ! grep -q MIXED $SB/py.calls'
check "never, at any step, a stage on a mixed copy" '! grep -q MIXED $SB/py.calls'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
