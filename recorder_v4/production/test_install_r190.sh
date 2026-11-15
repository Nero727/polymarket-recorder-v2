#!/bin/bash
# Offline harness for install_r190.sh (QMS #190) in a sandbox with the REAL flock: paths and pins set by sed; python3
# and cp stubbed only to kill at a chosen point; a crontab stub keeps the ubuntu crontab in $SB/crontab.
# Cases: A success (the five files, the crontab without exactly the union line and otherwise byte-identical, the union
# status `retired`, the failed soak's day files copied); D a new file does not import (after the crontab and status
# changes: all restored); E not the reviewed file; F an installed file not the expected version; F2 the union line not
# in the crontab; G a file changes while another process holds the label lock; H the label lock, H2 the union lock not
# obtained in time; I the worker killed after installing; J die() killed inside its restore; K --rollback after a
# success; K2 --rollback after a label was written (the new reader stays); M --rollback with a competitor.
# I, J, M: a competing client (flock -n on the label lock, every few ms) must never hold it between the installer
# taking it and its last write.  Linux (the box): bash test_install_r190.sh, beside the five files and the installer.
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
FILES="soak_check.py soak_declare.py eligibility.py rv4_research.py service_check.py"
UNION_LINE='27,57 * * * * /home/ubuntu/rv4_quality/union_windows_hourly.sh >> /home/ubuntu/rv4_quality/union_windows_hourly.log 2>&1'
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
dst() { case $1 in soak_*) echo $RL;; *) echo $Q;; esac; }
setup() {                               # $1: an alternative soak_check.py to install (default: the real one)
  SB=$(mktemp -d); export SB
  Q=$SB/home/rv4_quality; I=$SB/home/rv4_r190_incoming; RL=$SB/lib; SOAK=$SB/home/rv4prod_records/soak
  mkdir -p $SB/bin $Q/union/.status $Q/labels $I $RL $SOAK/checks_1794182400
  for f in $FILES; do echo "x = 'old $f'" > $(dst $f)/$f; cp $HERE/$f $I/; done
  cp $HERE/soak_identity.py $RL/
  [ -n "${1:-}" ] && cp $1 $I/soak_check.py
  echo '{"day": "20261113", "status": "fail"}' > $SOAK/checks_1794182400/day_20261113.json
  echo '{"t0": 1794182400}' > $SOAK/soak_declaration_1794182400.json
  printf '{"tool": "union_windows_hourly.sh", "at_utc": "2026-11-15T11:03:28Z", "outcome": "done", "detail": ""}\n' \
    > $Q/union/.status/last_run.json
  printf '%s\n' "MAILTO=\"\"" "*/10 * * * * /home/ubuntu/rv4_quality/eligibility_run.sh >> x.log 2>&1" "$UNION_LINE" \
    "12 * * * * /home/ubuntu/rv4_quality/coverage_hourly.sh >> y.log 2>&1" > $SB/crontab
  cp $SB/crontab $SB/crontab.orig
  cat > $SB/bin/crontab <<'EOF'
#!/bin/bash
[ "$1 $2" = "-u ubuntu" ] || exit 2
case $3 in -l) cat $SB/crontab;; *) cp "$3" $SB/crontab;; esac
EOF
  cat > $SB/bin/python3 <<'EOF'
#!/bin/bash
if [ -e $SB/kill_child ] && [[ "$*" == *within_ok* ]]; then kill -9 $PPID; exit 1; fi
exec /usr/bin/python3 "$@"
EOF
  cat > $SB/bin/cp <<'EOF'
#!/bin/bash
if [ -e $SB/kill_in_restore ] && [[ "$*" == *.restore* ]]; then rm -f $SB/kill_in_restore; kill -9 $PPID; exit 1; fi
exec /usr/bin/cp "$@"
EOF
  chmod +x $SB/bin/*
  python3 - $HERE/install_r190.sh $SB $I <<'EOF'
import sys, re, hashlib, pathlib
src, sb, inc = pathlib.Path(sys.argv[1]), sys.argv[2], pathlib.Path(sys.argv[3])
s = src.read_text()
for a, b in (("/home/ubuntu", f"{sb}/home"), ("/usr/local/lib/rv4prod", f"{sb}/lib"), ('[ "$(id -u)" = 0 ]', "true"),
             ("-o $(own $f) -g $(own $f) ", ""), ("chown ubuntu:ubuntu ", "true "), ("mkdir -p -m 700", "mkdir -p"),
             ("/usr/bin/python3", "python3")):
    assert a in s, a
    s = s.replace(a, b)
line = [x for x in s.split("\n") if x.startswith("UNION_LINE=")][0]       # the crontab line keeps the real paths
s = s.replace(line, "UNION_LINE='27,57 * * * * /home/ubuntu/rv4_quality/union_windows_hourly.sh >> "
                    "/home/ubuntu/rv4_quality/union_windows_hourly.log 2>&1'")
dirs = {f: f"{sb}/lib" if f.startswith("soak_") else f"{sb}/home/rv4_quality" for f in
        ("soak_check.py", "soak_declare.py", "eligibility.py", "rv4_research.py", "service_check.py")}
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
L() { echo $SB/home/rv4prod_records/install_r190; }
olds() { for f in $FILES; do [ "$(cat $(dst $f)/$f)" = "x = 'old $f'" ] || return 1; done
         cmp -s $SB/crontab $SB/crontab.orig && grep -q '"outcome": "done"' $Q/union/.status/last_run.json; }
news() { for f in $FILES; do cmp -s $I/$f $(dst $f)/$f || return 1; done; }
retired() { grep -q '"outcome": "retired"' $Q/union/.status/last_run.json && ! grep -q union_windows $SB/crontab \
            && [ "$(grep -vxF "$UNION_LINE" $SB/crontab.orig)" = "$(cat $SB/crontab)" ]; }
competitor() {
  ( while [ ! -e $SB/stop_comp ]; do flock -n $Q/.eligibility.lock -c "date +%s%N >> $SB/comp_h"; sleep 0.005; done ) &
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
setup; rc=$(inst)
check "exit 0, done, the five new files in their directories" '[ "$rc" = 0 ] && [ -e $(L)/done ] && news'
check "the union line removed, the other crontab lines byte-identical, the status retired" 'retired'
check "the failed soak's day files and declaration copied" \
  'tar -tf $(L)/failed_soak_1794182400_checks.tar | grep -q "checks_1794182400/day_20261113.json" && tar -tf $(L)/failed_soak_1794182400_checks.tar | grep -q soak_declaration_1794182400.json'
rm -rf $SB

echo "D: a new file does not import (after the crontab and status changes) -> all restored"
T=$(mktemp -d); printf 'raise SystemExit(3)\n' > $T/soak_check.py
setup $T/soak_check.py; rc=$(inst); rm -rf $T
check "exit 1, restored.ok, the old files, the old crontab and status" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && olds && grep -q "do not import" $(L)/stopped.txt'
rm -rf $SB

echo "E: not the reviewed file -> STOP before any change"
setup; echo "# x" >> $I/service_check.py; rc=$(inst)
check "exit 1, the old state, no mutation" '[ "$rc" = 1 ] && olds && [ ! -e $(L)/mutated ]'
rm -rf $SB

echo "F: an installed file is not the expected version -> STOP"
setup; echo "x = 'other'" > $Q/eligibility.py; rc=$(inst)
check "exit 1, no mutation" '[ "$rc" = 1 ] && [ ! -e $(L)/mutated ]'
rm -rf $SB

echo "F2: the union line is not in the crontab -> STOP"
setup; grep -vxF "$UNION_LINE" $SB/crontab.orig > $SB/crontab; rc=$(inst)
check "exit 1, no mutation" '[ "$rc" = 1 ] && [ ! -e $(L)/mutated ] && grep -q "exactly once" $(L)/stopped.txt'
rm -rf $SB

echo "G: a file changes while another process holds the label lock -> STOP inside the lock"
setup; ( flock 5; sleep 3 ) 5>>$Q/.eligibility.lock &
( sleep 1; echo "x = 'changed'" > $RL/soak_check.py ) & sleep 0.2; rc=$(inst); wait
check "exit 1, nothing installed, stopped inside the lock" '[ "$rc" = 1 ] && [ ! -e $(L)/mutated ] && grep -q "inside the lock" $(L)/stopped.txt'
rm -rf $SB

echo "H: the label lock is not obtained in time -> STOP"
setup; ( flock 5; sleep 6 ) 5>>$Q/.eligibility.lock & sleep 0.2; rc=$(LW=1 inst); wait
check "exit 1, the old state, nothing changed" '[ "$rc" = 1 ] && olds && grep -q "nothing changed" $SB/out.txt'
rm -rf $SB

echo "H2: the union lock is not obtained in time -> STOP, nothing changed"
setup; ( flock 5; sleep 6 ) 5>>$Q/.union_windows.lock & sleep 0.2; rc=$(LW=1 inst); wait
check "exit 1, the old state, nothing changed" '[ "$rc" = 1 ] && olds && [ ! -e $(L)/mutated ] && grep -q "nothing changed" $SB/out.txt'
rm -rf $SB

echo "I: the worker is killed after installing -> restored under the same locks, no competitor in between"
setup; touch $SB/kill_child; competitor; sleep 0.3; rc=$(inst); sleep 0.3; touch $SB/stop_comp
wait $CP
check "exit 1, the old state, restored.ok, recovered by the parent" '[ "$rc" = 1 ] && olds && [ -e $(L)/restored.ok ] && grep -q "without a verified restore" $(L)/stopped.txt'
check "no competitor held the lock between the lock and the last write" 'no_gap $(L)/locked_at'
rm -rf $SB

echo "J: die() is killed inside its restore -> the parent still restores, no competitor in between"
T=$(mktemp -d); printf 'raise SystemExit(3)\n' > $T/soak_check.py
setup $T/soak_check.py; touch $SB/kill_in_restore; competitor; sleep 0.3; rc=$(inst); sleep 0.3
touch $SB/stop_comp; wait $CP; rm -rf $T
check "exit 1, the old state, restored.ok" '[ "$rc" = 1 ] && olds && [ -e $(L)/restored.ok ] && grep -q "without a verified restore" $(L)/stopped.txt'
check "no competitor held the lock between the lock and the last write" 'no_gap $(L)/locked_at'
rm -rf $SB

echo "K: --rollback after a success, no label written since"
setup; rc=$(inst); rc2=$(inst --rollback)
check "installed, then the whole old state back" '[ "$rc" = 0 ] && [ "$rc2" = 0 ] && [ -e $(L)/rolled_back.ok ] && olds && [ ! -e $(L)/rollback_kept.txt ]'
rm -rf $SB

echo "K2: --rollback after a label was written -> the new reader stays, the rest is old"
setup; rc=$(inst); sleep 1.1; echo x > $Q/labels/eligibility_2026111500_v1.json.gz; rc2=$(inst --rollback)
others_old() { for f in soak_check.py soak_declare.py eligibility.py service_check.py; do
                 [ "$(cat $(dst $f)/$f)" = "x = 'old $f'" ] || return 1; done
               cmp -s $SB/crontab $SB/crontab.orig && grep -q '"outcome": "done"' $Q/union/.status/last_run.json; }
check "the reader kept and recorded, every other file, the crontab and the status old" \
  '[ "$rc2" = 0 ] && cmp -s $I/rv4_research.py $Q/rv4_research.py && grep -q kept $(L)/rollback_kept.txt && others_old'
rm -rf $SB

echo "M: --rollback with a competitor -> none between the lock and the last write"
setup; rc=$(inst); competitor; sleep 0.3; rc2=$(inst --rollback); sleep 0.3; touch $SB/stop_comp
wait $CP
check "rolled back" '[ "$rc2" = 0 ] && olds'
check "no competitor held the lock during the rollback" 'no_gap $(L)/rollback_locked_at'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
