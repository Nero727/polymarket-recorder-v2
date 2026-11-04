#!/bin/bash
# Harness for install_r187.sh (QMS #187) on the box, as root: the file part in a sandbox with the REAL flock (paths
# and pins set by sed), the MemoryMax part against the REAL systemd on a scratch unit rv4t187.service
# (/run/systemd/system, a sleep; never a recorder) with OLD 64M, NEW 128M, GUARD 40M.  A systemctl wrapper on PATH
# fails or kills only at a chosen point.  Cases: A success; B --rollback after a success (setting, live value, no
# drop-in, `systemctl cat` as before); C a MemoryMax drop-in already there; D the new file does not import (MemoryMax
# never touched); E set-property fails; F the unit restarts while another process holds the heavy lock; F2 another
# drop-in appears then (only `systemctl cat` differs); G --rollback refused while the unit uses more than OLD - GUARD;
# H the worker killed right after set-property (the parent's --recover).  Everything it creates is its own (the sandbox, the scratch unit and its control drop-in) and is
# removed at the end.  Run: sudo bash test_install_r187.sh, beside soak_check.py and the installer.
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
U=rv4t187.service; UF=/run/systemd/system/$U; CD=/etc/systemd/system.control/$U.d
OLD=67108864; NEW=134217728
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
[ "$(id -u)" = 0 ] || { echo "run as root"; exit 1; }
[ -e $UF ] || [ -e $CD ] && { echo "STOP: $UF or $CD exists (an earlier run?)"; exit 1; }
unit() {                                # $1: the ExecStart command line
  systemctl stop $U 2>/dev/null; rm -rf $CD
  printf '[Service]\nExecStart=%s\nMemoryMax=64M\nMemorySwapMax=0\n' "$1" > $UF
  systemctl daemon-reload && systemctl start $U && sleep 1
}
live() { cat /sys/fs/cgroup$(systemctl show $U -p ControlGroup --value)/memory.max; }
setting() { systemctl show $U -p MemoryMax --value; }
pid() { systemctl show $U -p MainPID --value; }
setup() {                               # $1: an alternative soak_check.py to install (default: the real one)
  SB=$(mktemp -d); export SB
  Q=$SB/home/rv4_quality; I=$SB/home/rv4_r187_incoming; RL=$SB/lib
  mkdir -p $SB/bin $Q $I $RL $SB/home/rv4prod_records
  echo "x = 'old soak_check.py'" > $RL/soak_check.py; cp $HERE/soak_check.py $I/
  [ -n "${1:-}" ] && cp $1 $I/soak_check.py
  cat > $SB/bin/systemctl <<'EOF'
#!/bin/bash
if [ -e $SB/fail_set ] && [ "$1" = set-property ] && [[ "$*" == *MemoryMax=134217728* ]]; then exit 1; fi
/usr/bin/systemctl "$@"; rc=$?
if [ -e $SB/kill_after_set ] && [ "$1" = set-property ] && [[ "$*" == *MemoryMax=134217728* ]]; then
  rm -f $SB/kill_after_set; kill -9 $PPID; fi
exit $rc
EOF
  chmod +x $SB/bin/*
  python3 - $HERE/install_r187.sh $SB $I <<'EOF'
import sys, re, hashlib, pathlib
src, sb, inc = pathlib.Path(sys.argv[1]), sys.argv[2], pathlib.Path(sys.argv[3])
s = src.read_text()
for a, b in (("/home/ubuntu", f"{sb}/home"), ("/usr/local/lib/rv4prod", f"{sb}/lib"),
             ("UNIT=recorder_v4.service", "UNIT=rv4t187.service"),
             ("OLD_B=552599552; NEW_B=1073741824; GUARD_B=41943040", "OLD_B=67108864; NEW_B=134217728; GUARD_B=41943040")):
    assert a in s, a
    s = s.replace(a, b)
for name, path in (("old", pathlib.Path(f"{sb}/lib/soak_check.py")), ("new", inc / "soak_check.py")):
    a = s.index(f"{name}() {{ case"); b = s.index("esac; }", a)
    h = hashlib.sha256(path.read_bytes()).hexdigest()
    s = s[:a] + re.sub(r"(  soak_check\.py\) echo )[0-9a-f]{64};;", rf"\g<1>{h};;", s[a:b]) + s[b:]
pathlib.Path(f"{sb}/install.sh").write_text(s)
EOF
}
inst() { PATH=$SB/bin:$PATH LOCK_WAIT=${LW:-20} bash $SB/install.sh "$@" > $SB/out.txt 2>&1; echo $?; }
L() { echo $SB/home/rv4prod_records/install_r187; }
oldf() { [ "$(cat $RL/soak_check.py)" = "x = 'old soak_check.py'" ]; }
newf() { cmp -s $I/soak_check.py $RL/soak_check.py; }
as_before() { [ "$(live)" = $OLD ] && [ "$(setting)" = $OLD ] && [ ! -e $CD/50-MemoryMax.conf ]; }
after_precheck() {      # F, F2: change the unit only after the installer recorded it (then it waits for the lock)
  local n=0; while [ ! -e $(L)/locked_at ] && [ ! -e $(L)/cat.before ] && [ $n -lt 300 ]; do sleep 0.02; n=$((n+1)); done
  sleep 0.3
}
SLEEP="/bin/sleep 3600"

echo "A: success"
unit "$SLEEP"; P0=$(pid); setup; rc=$(inst)
check "exit 0, done, the new file" '[ "$rc" = 0 ] && [ -e $(L)/done ] && newf'
check "live and set 128M, the drop-in, no restart" '[ "$(live)" = $NEW ] && [ "$(setting)" = $NEW ] && grep -qx "MemoryMax=$NEW" $CD/50-MemoryMax.conf && [ "$(pid)" = "$P0" ]'

echo "B: --rollback after A"
rc=$(inst --rollback)
check "exit 0, rolled back: the old file, 64M live and set, no drop-in, systemctl cat as before, no restart" '[ "$rc" = 0 ] && [ -e $(L)/rolled_back.ok ] && oldf && as_before && cmp -s $(L)/cat.restored $(L)/cat.before && [ "$(pid)" = "$P0" ]'
rm -rf $SB

echo "C: a MemoryMax drop-in already there -> STOP, nothing changed"
unit "$SLEEP"; systemctl set-property $U MemoryMax=$OLD; setup; rc=$(inst)
check "exit 1, the old file, no mutation" '[ "$rc" = 1 ] && oldf && [ ! -e $(L)/mutated ] && [ ! -e $(L)/mm_mutated ] && grep -q "drop-in" $(L)/stopped.txt'
rm -rf $SB

echo "D: the new file does not import -> restored, MemoryMax never touched"
unit "$SLEEP"; T=$(mktemp -d); printf 'raise SystemExit(3)\n' > $T/soak_check.py
setup $T/soak_check.py; rc=$(inst); rm -rf $T
check "exit 1, restored.ok, the old file, no MemoryMax change" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && oldf && [ ! -e $(L)/mm_mutated ] && as_before && grep -q "does not import" $(L)/stopped.txt'
rm -rf $SB

echo "E: set-property fails -> both restored"
unit "$SLEEP"; setup; touch $SB/fail_set; rc=$(inst)
check "exit 1, restored.ok, the old file, 64M, no drop-in" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && [ -e $(L)/mm_restored.ok ] && oldf && as_before && grep -q "set-property" $(L)/stopped.txt'
rm -rf $SB

echo "F: the unit restarts while another process holds the heavy lock -> STOP inside the lock"
unit "$SLEEP"; setup; ( flock 5; sleep 4 ) 5>>$Q/.heavy.lock &
( after_precheck; systemctl restart $U ) & sleep 0.2; rc=$(inst); wait
check "exit 1, nothing changed, stopped inside the lock" '[ "$rc" = 1 ] && oldf && [ ! -e $(L)/mutated ] && as_before && grep -q "inside the lock" $(L)/stopped.txt'
rm -rf $SB

echo "F2: another drop-in appears while another process holds the heavy lock -> STOP inside the lock (187 note)"
unit "$SLEEP"; setup; ( flock 5; sleep 4 ) 5>>$Q/.heavy.lock &
( after_precheck; systemctl set-property $U CPUWeight=200 ) & sleep 0.2; rc=$(inst); wait
check "exit 1, nothing changed, stopped inside the lock" '[ "$rc" = 1 ] && oldf && [ ! -e $(L)/mutated ] && as_before && grep -q "inside the lock" $(L)/stopped.txt'
rm -rf $SB

echo "G: --rollback refused while the unit uses more than OLD - GUARD (24 MiB)"
unit "/usr/bin/python3 -c \"x = bytes([1]) * (40 << 20); import time; time.sleep(3600)\""; sleep 1
setup; rc=$(inst); rc2=$(inst --rollback)
check "installed, then exit 2: the old file back, 128M kept, the reason recorded" '[ "$rc" = 0 ] && [ "$rc2" = 2 ] && oldf && [ "$(live)" = $NEW ] && grep -q "risks an OOM kill" $(L)/stopped.txt && [ ! -e $(L)/rolled_back.ok ]'
rm -rf $SB

echo "H: the worker killed right after set-property -> the parent restores both"
unit "$SLEEP"; setup; touch $SB/kill_after_set; rc=$(inst)
check "exit 1, restored.ok, the old file, 64M, no drop-in" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && oldf && as_before && grep -q "without a verified restore" $(L)/stopped.txt'
rm -rf $SB

systemctl stop $U 2>/dev/null; rm -rf $CD; rm -f $UF; systemctl daemon-reload
check "cleanup: no scratch unit, no control drop-in" '[ ! -e $UF ] && [ ! -e $CD ] && ! systemctl is-active --quiet $U'
[ $fail = 0 ] && echo "ALL PASS" || echo "SOME FAILED"
exit $fail
