#!/bin/bash
# Offline harness for install_r188.sh (QMS #188) in a sandbox with the REAL flock: paths and pins set by sed; python3
# and cp stubbed only to kill at a chosen point; a systemctl stub for the one-time reset of the five failed scopes
# (it reports ActiveState=failed for the listed ones except $SB/not_failed, and records each reset-failed).
# Cases: A success (the seven files in their directories, the five scopes recorded then reset, a scope not failed left
# alone); D a new file does not import; E not the reviewed file; F an installed file not the expected version; G a file
# changes while another process holds the heavy lock; H the lock not obtained in time; I the worker killed after
# installing; H2 aux_mem_watch's lock not obtained in time; J die() killed inside its restore; K --rollback after a success; M --rollback with a competitor.
# I, J, M: a competing client (flock -n on the heavy lock, every few ms) must never hold it between the installer
# taking it and its last write.  Linux (the box): bash test_install_r188.sh, beside the six files and the installer.
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
FILES="soak_sampler.py soak_check.py soak_declare.py aux_mem_watch.py segments_unit.py union_windows_hourly.sh eligibility_run.sh"
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
dst() { case $1 in soak_*|aux_mem_watch.py) echo $RL;; *) echo $Q;; esac; }
setup() {                               # $1: an alternative soak_check.py to install (default: the real one)
  SB=$(mktemp -d); export SB
  Q=$SB/home/rv4_quality; I=$SB/home/rv4_r188_incoming; RL=$SB/lib
  mkdir -p $SB/bin $Q $I $RL $SB/home/rv4prod_records $SB/auxwatch
  for f in $FILES; do echo "x = 'old $f'" > $(dst $f)/$f; cp $HERE/$f $I/; done
  cp $HERE/soak_identity.py $RL/
  [ -n "${1:-}" ] && cp $1 $I/soak_check.py
  cat > $SB/bin/python3 <<'EOF'
#!/bin/bash
if [ -e $SB/kill_child ] && [[ "$*" == *planned_obs* ]]; then kill -9 $PPID; exit 1; fi
exec /usr/bin/python3 "$@"
EOF
  cat > $SB/bin/cp <<'EOF'
#!/bin/bash
if [ -e $SB/kill_in_restore ] && [[ "$*" == *.restore* ]]; then rm -f $SB/kill_in_restore; kill -9 $PPID; exit 1; fi
exec /usr/bin/cp "$@"
EOF
  cat > $SB/bin/systemctl <<'EOF'
#!/bin/bash
case $1 in
  show) u=$2; grep -qx "$u" $SB/not_failed 2>/dev/null && st=inactive || st=failed
        echo "Id=$u"; echo "ActiveState=$st"; echo "Result=timeout"; echo "InactiveEnterTimestamp=x";;
  reset-failed) [ -e $SB/home/rv4prod_records/install_r188/reset_$2.txt ] && echo "$2 recorded-first" >> $SB/resets \
                  || echo "$2 unrecorded" >> $SB/resets;;
  list-units) echo "none";;
esac
EOF
  chmod +x $SB/bin/*
  python3 - $HERE/install_r188.sh $SB $I <<'EOF'
import sys, re, hashlib, pathlib
src, sb, inc = pathlib.Path(sys.argv[1]), sys.argv[2], pathlib.Path(sys.argv[3])
s = src.read_text()
for a, b in (("/var/lib/rv4_auxwatch", f"{sb}/auxwatch"), ("/home/ubuntu", f"{sb}/home"), ("/usr/local/lib/rv4prod", f"{sb}/lib"), ('[ "$(id -u)" = 0 ]', "true"),
             ("-o $(own $f) -g $(own $f) ", ""), ("mkdir -p -m 700", "mkdir -p"), ("/usr/bin/python3", "python3")):
    assert a in s, a
    s = s.replace(a, b)
dirs = {f: f"{sb}/lib" if f.startswith(("soak_", "aux_")) else f"{sb}/home/rv4_quality" for f in
        ("soak_sampler.py", "soak_check.py", "soak_declare.py", "aux_mem_watch.py", "segments_unit.py",
         "union_windows_hourly.sh", "eligibility_run.sh")}
for name, d in (("old", None), ("new", inc)):
    a = s.index(f"{name}() {{ case"); b = s.index("esac; }", a); body = s[a:b]
    for f in dirs:
        h = hashlib.sha256(pathlib.Path(d / f if d else f"{dirs[f]}/{f}").read_bytes()).hexdigest()
        body, n = re.subn(rf"(  {re.escape(f)}\) echo )[0-9A-Za-z_]+;;", rf"\g<1>{h};;", body)
        assert n == 1, (name, f)
    s = s[:a] + body + s[b:]
pathlib.Path(f"{sb}/install.sh").write_text(s)
EOF
}
inst() { PATH=$SB/bin:$PATH LOCK_WAIT=${LW:-20} bash $SB/install.sh "$@" > $SB/out.txt 2>&1; echo $?; }
L() { echo $SB/home/rv4prod_records/install_r188; }
olds() { for f in $FILES; do [ "$(cat $(dst $f)/$f)" = "x = 'old $f'" ] || return 1; done; }
news() { for f in $FILES; do cmp -s $I/$f $(dst $f)/$f || return 1; done; }
competitor() {
  ( while [ ! -e $SB/stop_comp ]; do flock -n $Q/.heavy.lock -c "date +%s%N >> $SB/comp_h"; sleep 0.005; done ) &
  CP=$!
}
last_write() {                          # the installer's last write into its records, in ns
  find $(L) -maxdepth 1 -type f -printf "%T@\n" | sort -n | tail -1 | awk '{printf "%.0f", $1 * 1e9}'
}
no_gap() {                              # $1: the installer's lock time file
  local a e; a=$(cat $1); e=$(last_write)
  [ -s $SB/comp_h ] && awk -v a=$a -v e=$e '($1 > a && $1 < e) {bad++} ($1 > e) {late++}
    END {if (!(late && !bad)) printf "    (competitor records inside the hold: %d, after the last write: %d)\n", bad, late
         exit !(late && !bad)}' $SB/comp_h
}

echo "A: success"
setup; echo "run-r76ae17e15d5c47a5b5fb011ec46bb237.scope" > $SB/not_failed; rc=$(inst)
check "exit 0, done, the seven new files in their directories" '[ "$rc" = 0 ] && [ -e $(L)/done ] && news'
check "the four failed scopes recorded first, then reset; the one not failed left alone" \
  '[ "$(grep -c recorded-first $SB/resets)" = 4 ] && ! grep -q unrecorded $SB/resets && grep -q "run-r76ae17e15d5c47a5b5fb011ec46bb237.scope not failed; left alone" $(L)/reset.txt && [ "$(ls $(L)/reset_*.scope.txt | wc -l)" = 5 ]'
rm -rf $SB

echo "D: a new file does not import -> all restored, nothing reset"
T=$(mktemp -d); printf '# planned_obs\nraise SystemExit(3)\n' > $T/soak_check.py
setup $T/soak_check.py; rc=$(inst); rm -rf $T
check "exit 1, restored.ok, the old files, no reset" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && olds && grep -q "do not import" $(L)/stopped.txt && [ ! -e $SB/resets ]'
rm -rf $SB

echo "E: not the reviewed file -> STOP before any change"
setup; echo "# x" >> $I/eligibility_run.sh; rc=$(inst)
check "exit 1, the old files, no mutation" '[ "$rc" = 1 ] && olds && [ ! -e $(L)/mutated ]'
rm -rf $SB

echo "F: an installed file is not the expected version -> STOP"
setup; echo "x = 'other'" > $Q/segments_unit.py; rc=$(inst)
check "exit 1, no mutation" '[ "$rc" = 1 ] && [ ! -e $(L)/mutated ]'
rm -rf $SB

echo "G: a file changes while another process holds the heavy lock -> STOP inside the lock"
setup; ( flock 5; sleep 3 ) 5>>$Q/.heavy.lock &
( sleep 1; echo "x = 'changed'" > $RL/soak_check.py ) & sleep 0.2; rc=$(inst); wait
check "exit 1, nothing installed, stopped inside the lock" '[ "$rc" = 1 ] && [ ! -e $(L)/mutated ] && grep -q "inside the lock" $(L)/stopped.txt'
rm -rf $SB

echo "H: the lock is not obtained in time -> STOP"
setup; ( flock 5; sleep 6 ) 5>>$Q/.heavy.lock & sleep 0.2; rc=$(LW=1 inst); wait
check "exit 1, the old files, nothing changed" '[ "$rc" = 1 ] && olds && grep -q "nothing changed" $SB/out.txt'
rm -rf $SB

echo "H2: aux_mem_watch's lock is not obtained in time -> STOP, nothing changed"
setup; ( flock 5; sleep 6 ) 5>>$SB/auxwatch/.lock & sleep 0.2; rc=$(LW=1 inst); wait
check "exit 1, the old files, nothing changed" '[ "$rc" = 1 ] && olds && [ ! -e $(L)/mutated ] && grep -q "nothing changed" $SB/out.txt'
rm -rf $SB

echo "I: the worker is killed after installing -> restored under the same lock, no competitor in between"
setup; touch $SB/kill_child; competitor; sleep 0.3; rc=$(inst); sleep 0.3; touch $SB/stop_comp
wait $CP
check "exit 1, the old files, restored.ok, recovered by the parent, nothing reset" '[ "$rc" = 1 ] && olds && [ -e $(L)/restored.ok ] && grep -q "without a verified restore" $(L)/stopped.txt && [ ! -e $SB/resets ]'
check "no competitor held the lock between the lock and the last write" 'no_gap $(L)/locked_at'
rm -rf $SB

echo "J: die() is killed inside its restore -> the parent still restores, no competitor in between"
T=$(mktemp -d); printf '# planned_obs\nraise SystemExit(3)\n' > $T/soak_check.py
setup $T/soak_check.py; touch $SB/kill_in_restore; competitor; sleep 0.3; rc=$(inst); sleep 0.3
touch $SB/stop_comp; wait $CP; rm -rf $T
check "exit 1, the old files, restored.ok" '[ "$rc" = 1 ] && olds && [ -e $(L)/restored.ok ] && grep -q "without a verified restore" $(L)/stopped.txt'
check "no competitor held the lock between the lock and the last write" 'no_gap $(L)/locked_at'
rm -rf $SB

echo "K: --rollback after a success"
setup; rc=$(inst); rc2=$(inst --rollback)
check "installed, then the old files back" '[ "$rc" = 0 ] && [ "$rc2" = 0 ] && [ -e $(L)/rolled_back.ok ] && olds'
rm -rf $SB

echo "M: --rollback with a competitor -> none between the lock and the last write"
setup; rc=$(inst); competitor; sleep 0.3; rc2=$(inst --rollback); sleep 0.3; touch $SB/stop_comp
wait $CP
check "rolled back" '[ "$rc2" = 0 ] && olds'
check "no competitor held the lock during the rollback" 'no_gap $(L)/rollback_locked_at'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
