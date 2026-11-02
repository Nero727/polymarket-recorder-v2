#!/bin/bash
# Offline harness for restart_staggered.sh (E3, DESIGN_SOAK.md) in a sandbox with the REAL flock: paths set by sed;
# the eligible-minute test is a file ($SB/eligible); stop_evidence.py is a stub that returns a scripted sequence of
# exit codes (FAKE_SEQ) and writes the operation report.
# Cases: A success; B aux prechecks fail then pass (retried); C the aux's G fails -> the main untouched; D the new
# aux's first coverage hour not ok; E that hour never written; F the main's G fails; G the slot ends before the aux;
# H the slot ends between the aux and the main; I aux_mem_watch's lock not obtained; J a recorder not active.
# Linux (the box): bash test_restart_staggered.sh, beside restart_staggered.sh.
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
AUXOLD=1793523702_49ba4271; AUXNEW=1793600000_aaaa0001; MAINOLD=1793567054_06dca8d3; MAINNEW=1793600000_bbbb0001
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
setup() {
  SB=$(mktemp -d); export SB
  mkdir -p $SB/bin $SB/lib $SB/var/auxwatch $SB/var/sb $SB/home/rv4_quality/coverage $SB/home/rv4prod_records
  echo '{"format":2,"units":{"recorder_v4":{"status":"observed","pid":5,"start_ticks":1,"sessions":["dev/session_'$MAINOLD'"]},"recorder_v4_aux":{"status":"observed","pid":6,"start_ticks":2,"sessions":["second/session_'$AUXOLD'"]}}}' \
    > $SB/var/sb/session_boot_20261101.jsonl
  touch $SB/eligible
  cat > $SB/lib/stop_evidence.py <<'EOF'
import json, os, sys
sb = os.environ["SB"]
open(sb + "/calls", "a").write(" ".join(sys.argv[1:]) + "\n")
seq = os.environ.get("FAKE_SEQ", "0 0").split()
n = int(open(sb + "/n").read()) if os.path.exists(sb + "/n") else 0
open(sb + "/n", "w").write(str(n + 1))
rc = int(seq[n]) if n < len(seq) else 0
unit = sys.argv[sys.argv.index("--restart") + 1]
rep = sys.argv[sys.argv.index("--report") + 1]
new = os.environ["AUXNEW"] if unit == "recorder_v4_aux" else os.environ["MAINNEW"]
stages = ["precheck_failed"] if rc == 3 else ["stop_issued", "stopped", "start_issued", "started", "gated", "done"]
json.dump({"new_session": new if rc != 3 else None, "rc": rc, "gate_pass": rc == 0, "stages": [{"stage": s} for s in stages]},
          open(rep, "w"))
if unit == "recorder_v4_aux" and rc == 0 and os.environ.get("FAKE_UNELIGIBLE_AFTER_AUX"):
    os.remove(sb + "/eligible")
sys.exit(rc)
EOF
  cat > $SB/bin/systemctl <<'EOF'
#!/bin/bash
[ "$1" = is-active ] && [ ! -e $SB/inactive ]
EOF
  chmod +x $SB/bin/*
  python3 - $HERE/restart_staggered.sh $SB <<'EOF'
import sys, pathlib, re
src, sb = pathlib.Path(sys.argv[1]), sys.argv[2]
s = src.read_text()
for a, b in (("/usr/local/lib/rv4prod", f"{sb}/lib"), ("/var/lib/rv4_auxwatch", f"{sb}/var/auxwatch"),
             ("/var/lib/rv4_sessionboot", f"{sb}/var/sb"), ("/home/ubuntu", f"{sb}/home"),
             ('[ "$(id -u)" = 0 ]', "true")):
    s = s.replace(a, b)
a = s.index("eligible() {"); b = s.index("\n}\n", a) + 3
s = s[:a] + "eligible() { [ -e $SB/eligible ]; }\n" + s[b:]
pathlib.Path(f"{sb}/rs.sh").write_text(s)
EOF
}
cov() { echo "{\"sessions\": {\"session_$AUXNEW\": {\"status\": \"$1\"}}}" > $SB/home/rv4_quality/coverage/coverage_second_$(python3 -c \
          "import time; print(time.strftime('%Y%m%d%H', time.gmtime(${AUXNEW%%_*})))").json; }
run() { PATH=$SB/bin:$PATH POLL=0.1 AUX_COV_WAIT=${ACW:-3} LOCK_WAIT=${LW:-5} AUXNEW=$AUXNEW MAINNEW=$MAINNEW \
          bash $SB/rs.sh --slot-end $(( $(date -u +%s) + ${SLOT:-60} )) --label S4 > $SB/out.txt 2>&1; echo $?; }
S() { python3 -c "import json, glob, sys; print(json.load(open(glob.glob(sys.argv[1] + '/home/rv4prod_records/soak/restart_*/summary.json')[0]))[sys.argv[2]])" $SB "$1"; }
mains() { grep -c -- "--restart recorder_v4 " $SB/calls 2>/dev/null || true; }

echo "A: success"
setup; cov ok; rc=$(run)
check "exit 0, summary done, aux then main, the main checked against the new aux and its coverage" \
  '[ "$rc" = 0 ] && [ "$(S status)" = done ] && head -1 $SB/calls | grep -q "recorder_v4_aux --expect-session second/$AUXOLD" && tail -1 $SB/calls | grep -q -- "--restart recorder_v4 --expect-session dev/$MAINOLD --aux-session $AUXNEW --coverage-dir $SB/home/rv4_quality/coverage --window-min 4-9"'
rm -rf $SB

echo "B: the aux's prechecks fail twice, then pass -> retried"
setup; cov ok; rc=$(FAKE_SEQ="3 3 0 0" run)
check "exit 0, four calls" '[ "$rc" = 0 ] && [ "$(wc -l < $SB/calls)" = 4 ]'
rm -rf $SB

echo "C: the aux's G fails -> stop, the main untouched"
setup; cov ok; rc=$(FAKE_SEQ="2" run)
check "exit 1, stopped_after_aux, no main call" '[ "$rc" = 1 ] && [ "$(S status)" = stopped_after_aux ] && [ "$(mains)" = 0 ]'
rm -rf $SB

echo "D: the new aux's first coverage hour is not ok -> stop, the main untouched"
setup; cov unknown; rc=$(run)
check "exit 1, no main call" '[ "$rc" = 1 ] && [ "$(mains)" = 0 ] && grep -q "is unknown" $SB/out.txt'
rm -rf $SB

echo "E: that hour is never written -> stop after the wait, the main untouched"
setup; rc=$(ACW=1 run)
check "exit 1, no main call" '[ "$rc" = 1 ] && [ "$(mains)" = 0 ] && grep -q "not written" $SB/out.txt'
rm -rf $SB

echo "F: the main's G fails -> exit 1"
setup; cov ok; rc=$(FAKE_SEQ="0 2" run)
check "exit 1, stopped_after_main" '[ "$rc" = 1 ] && [ "$(S status)" = stopped_after_main ]'
rm -rf $SB

echo "G: the slot ends before the aux could run -> exit 2, nothing restarted"
setup; rm $SB/eligible; rc=$(SLOT=1 run)
check "exit 2, slot_ended, no call" '[ "$rc" = 2 ] && [ "$(S status)" = slot_ended ] && [ ! -e $SB/calls ]'
rm -rf $SB

echo "H: the slot ends between the aux and the main -> exit 2, the aux restarted"
setup; cov ok; rc=$(FAKE_UNELIGIBLE_AFTER_AUX=1 SLOT=2 run)
check "exit 2, slot_ended, the aux recorded, no main call" '[ "$rc" = 2 ] && [ "$(S status)" = slot_ended ] && [ "$(mains)" = 0 ] && grep -q "the aux was restarted" $SB/out.txt'
rm -rf $SB

echo "I: aux_mem_watch's lock is not obtained -> exit 1, nothing called"
setup; cov ok; ( flock 7; sleep 3 ) 7>>$SB/var/auxwatch/.lock & sleep 0.3; rc=$(LW=1 run); wait
check "exit 1, no call" '[ "$rc" = 1 ] && [ ! -e $SB/calls ]'
rm -rf $SB

echo "J: a recorder is not active -> exit 1, nothing called"
setup; cov ok; touch $SB/inactive; rc=$(run)
check "exit 1, no call" '[ "$rc" = 1 ] && [ ! -e $SB/calls ]'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
