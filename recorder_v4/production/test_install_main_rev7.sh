#!/bin/bash
# Offline harness for install_main_rev7.sh (QMS #180r1 E0, revised at #181) in a sandbox with the REAL flock: paths,
# pins and root-only steps set by sed; systemctl, `install`, /proc and stop_evidence.py stubbed.  The stub
# stop_evidence.py writes the operation record of a chosen outcome (FAKE_RC, FAKE_STAGES) and, on success, the new
# session's manifest; `--recover` is recorded and starts the main when FAKE_RECOVER_STARTS is set.
# Cases: A success, pending its verification; B the package not at its old pins; C a failed precheck (rc 3); D the new
# package does not import; E G failed after the restart (rc 2); F aux_mem_watch's lock not obtained; G a signal during
# the install; H a kill during the install, then --recover; N1 a crash before any stage, the lifecycle unchanged ->
# restored; N2 (#181-R4) stop done, start failed, then a crash: no restore, --recover, the record kept; N3 a crash with
# no record but a changed lifecycle -> no restore; O the new session not naming rev 7; P not observed within 5 min;
# V --verify (not written yet, ok, not ok); K --rollback after --verify; K2 while it is pending; K3 after it failed;
# M, M2 failed-precheck rollbacks (each attempt resolved as stopping nothing, then verified); R1a, R1b (#181r2-R1) a
# rollback that stopped and did not complete (G failed, killed): --verify refuses; R1c, R1d (#181r3-R1) exit 1 after a
# stop with a live or a down main: the rev6e files are not put back; R2, R2b (#181r3-R2) a retry after an unresolved
# attempt, and a second invocation queued on the lock, are refused without touching the earlier evidence.
# Linux (the box): bash test_install_main_rev7.sh, beside install_main_rev7.sh.
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
FILES="make_v4.py raw_replay.py test_recorder_v4.py book_poller.py raw_capture.py recorder_v4_proposed.py"
S2=1792650853_838b93e3
NEWS=1793700000_bbbb0001
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
sha() { sha256sum "$1" | cut -c1-64; }
setup() {
  SB=$(mktemp -d); export SB
  R=$SB/home/rv4; P=$SB/home/rv4_7b; L=$SB/home/rv4prod_records/install_main_rev7; COV=$SB/home/rv4_quality/coverage
  mkdir -p $R/.venv/bin $P $SB/bin $SB/lib $SB/var/auxwatch $SB/var/sb $SB/var/stopev $SB/raw/dev/session_$S2 \
    $SB/cron.d $SB/home/rv4prod_records $COV $SB/proc/sys/kernel/random $SB/proc/513
  echo d2137d07-1323-485e-946a-e008e7f6927a > $SB/proc/sys/kernel/random/boot_id
  echo "513 (python) S 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 41266342 0 0" > $SB/proc/513/stat
  echo 513 > $SB/pid
  ln -s "$(command -v python3)" $R/.venv/bin/python
  for f in $FILES; do echo "# old $f" > $R/$f; echo "# new $f" > $P/$f; done
  echo "STOP_FEED_S = 10.0" >> $P/recorder_v4_proposed.py
  echo "# ref" | tee $R/ref_meta_outcome.py > $P/ref_meta_outcome.py
  echo "# aux" > $P/rv4_aux.py; echo "# aux test" > $P/test_rv4_aux.py
  (cd $R && sha256sum -b $FILES ref_meta_outcome.py > SHA256SUMS)
  (cd $P && sha256sum -b $FILES ref_meta_outcome.py rv4_aux.py test_rv4_aux.py > SHA256SUMS)
  echo '{"format":2,"units":{"recorder_v4":{"status":"observed","pid":513,"start_ticks":41266342,"sessions":["dev/session_'$S2'"]},"recorder_v4_aux":{"status":"observed","pid":6,"start_ticks":2,"sessions":["second/session_1793523702_49ba4271"]}}}' \
    > $SB/var/sb/session_boot_20261101.jsonl
  echo '{"t":1}' > $SB/var/stopev/lifecycle_20261101.jsonl
  echo "* * * * * root x" > $SB/cron.d/rv4-stop-evidence
  cat > $SB/lib/stop_evidence.py <<'EOF'
import json, os, sys
sb = os.environ["SB"]
open(sb + "/calls", "a").write(" ".join(sys.argv[1:]) + "\n")
if os.environ.get("FAKE_SLEEP"):                                   # a slow operation (a queued second invocation)
    import time
    time.sleep(float(os.environ["FAKE_SLEEP"]))
if "--recover" in sys.argv:
    if os.environ.get("FAKE_RECOVER_STARTS"):
        if os.path.exists(sb + "/inactive"):
            os.remove(sb + "/inactive")
    sys.exit(0)
rc = int(os.environ.get("FAKE_RC", "0"))
rep = sys.argv[sys.argv.index("--report") + 1]
full = "stop_issued stopped stop_record start_issued started gated new_session done"
stages = os.environ.get("FAKE_STAGES", {0: full, 2: full, 4: full, 3: "precheck_failed", 1: ""}[rc]).split()
if rc in (0, 2, 4) or os.environ.get("FAKE_PID_CHANGE") or os.environ.get("FAKE_KILL_PARENT"):
    n = int(open(sb + "/restarts").read()) + 1 if os.path.exists(sb + "/restarts") else 1
    open(sb + "/restarts", "w").write(str(n))
    open(sb + "/pid", "w").write(f"{800 + n}\n")                   # a new lifecycle each restart
if os.environ.get("FAKE_DOWN"):
    open(sb + "/pid", "w").write("0\n")
    open(sb + "/inactive", "w").write("")
if rc == 0:
    d = sb + "/raw/dev/session_" + os.environ["NEWS"]
    os.makedirs(d, exist_ok=True)
    json.dump({"sources_sha256": json.loads(os.environ["FAKE_SOURCES"])}, open(d + "/session_manifest.json", "w"))
if stages:
    json.dump({"new_session": os.environ["NEWS"], "rc": rc, "stages": [{"stage": s} for s in stages],
               "new_observed_after_s": float(os.environ.get("FAKE_OBS", "30"))}, open(rep, "w"))
if os.environ.get("FAKE_KILL_PARENT"):                             # the installer dies after the stop and start
    import signal
    os.kill(os.getppid(), signal.SIGKILL)
sys.exit(rc)
EOF
  cat > $SB/bin/systemctl <<'EOF'
#!/bin/bash
case "$1" in
  is-active) [ ! -e $SB/inactive ];;
  show) cat $SB/pid;;
  *) exit 1;;
esac
EOF
  cat > $SB/bin/install <<'EOF'
#!/bin/bash
n=$(cat $SB/install_count 2>/dev/null || echo 0); n=$((n + 1)); echo $n > $SB/install_count
if [ -e $SB/kill_at ] && [ "$n" = "$(cat $SB/kill_at)" ]; then kill -$(cat $SB/kill_sig) $PPID; sleep 1; fi
exec /usr/bin/install "$@"
EOF
  chmod +x $SB/bin/*
  pins
  python3 -c "import json, sys, hashlib
h = lambda p: hashlib.sha256(open(p, 'rb').read()).hexdigest()
d = sys.argv[1]
F = ('recorder_v4_proposed.py', 'raw_capture.py', 'book_poller.py', 'ref_meta_outcome.py')
m = {f: h(d + '/home/rv4/' + f) for f in F}
json.dump({'sources_sha256': m}, open(d + '/raw/dev/session_$S2/session_manifest.json', 'w'))
open(d + '/sources_new', 'w').write(json.dumps({f: h(d + '/home/rv4_7b/' + f) for f in F}))
open(d + '/sources_old', 'w').write(json.dumps(m))" $SB
}
pins() {                                # the installer with the sandbox's paths and the files' pins
  python3 - $HERE/install_main_rev7.sh $SB <<'EOF'
import sys, re, hashlib, pathlib
src, sb = pathlib.Path(sys.argv[1]), sys.argv[2]
s = src.read_text()
for a, b in (("/home/ubuntu", f"{sb}/home"), ("/var/lib/rv4_auxwatch", f"{sb}/var/auxwatch"),
             ("/var/lib/rv4_sessionboot", f"{sb}/var/sb"), ("/var/lib/rv4_stopev", f"{sb}/var/stopev"),
             ("/usr/local/lib/rv4prod", f"{sb}/lib"), ("/srv/rv4prod/raw", f"{sb}/raw"), ("/etc/cron.d", f"{sb}/cron.d"),
             ("PROC=/proc", f"PROC={sb}/proc"), ('[ "$(id -u)" = 0 ]', "true"),
             ("install -m 644 -o ubuntu -g ubuntu", "install -m 644"), ("chown ubuntu:ubuntu", "true")):
    s = s.replace(a, b)
h = lambda p: hashlib.sha256(pathlib.Path(p).read_bytes()).hexdigest()
R, P = f"{sb}/home/rv4", f"{sb}/home/rv4_7b"
newsums = b"".join(l + b"\n" for l in pathlib.Path(f"{P}/SHA256SUMS").read_bytes().split(b"\n")
                   if l and not l.endswith((b" *rv4_aux.py", b" *test_rv4_aux.py")))
for name, d in (("old", R), ("new", P)):
    a = s.index(f"{name}() {{ case"); b = s.index("esac; }", a); body = s[a:b]
    for f in ("make_v4.py", "raw_replay.py", "test_recorder_v4.py", "book_poller.py", "raw_capture.py",
              "recorder_v4_proposed.py"):
        body = re.sub(rf"(  {re.escape(f)}\) echo )[0-9a-f]{{64}};;", rf"\g<1>{h(f'{d}/{f}')};;", body)
    sums = h(f"{R}/SHA256SUMS") if name == "old" else hashlib.sha256(newsums).hexdigest()
    body = re.sub(r"(  SHA256SUMS\) echo )[0-9a-f]{64};;", rf"\g<1>{sums};;", body)
    s = s[:a] + body + s[b:]
s = re.sub(r"SE_PIN=\S+", f"SE_PIN={h(sb + '/lib/stop_evidence.py')}", s)
s = re.sub(r"P_SUMS=\S+", f"P_SUMS={h(P + '/SHA256SUMS')}", s)
s = re.sub(r"REF=\S+", f"REF={h(R + '/ref_meta_outcome.py')}", s)
pathlib.Path(f"{sb}/install.sh").write_text(s)
EOF
}
inst() { PATH=$SB/bin:$PATH LOCK_WAIT=${LW:-20} NEWS=$NEWS FAKE_SOURCES=${FS:-$(cat $SB/sources_new)} \
           bash $SB/install.sh "$@" > $SB/out.txt 2>&1; echo $?; }
olds() { for f in $FILES; do [ "$(cat $R/$f)" = "# old $f" ] || return 1; done; (cd $R && sha256sum -c --quiet SHA256SUMS); }
news() { for f in $FILES; do cmp -s $P/$f $R/$f || return 1; done; ! grep -q rv4_aux $R/SHA256SUMS \
           && (cd $R && sha256sum -c --quiet --strict SHA256SUMS); }
restarted() { [ -e $SB/calls ] && grep -q -- "--restart recorder_v4" $SB/calls; }
recovered() { [ -e $SB/calls ] && grep -q -- "--recover" $SB/calls; }
coverage() { echo "{\"sessions\": {\"session_$NEWS\": {\"status\": \"$1\"}}}" > $COV/coverage_dev_$(python3 -c \
               "import time; print(time.strftime('%Y%m%d%H', time.gmtime(${NEWS%%_*})))").json; }

echo "A: success -> restarted and gated, pending its verification"
setup; rc=$(inst)
check "exit 0, transition_pending, not done, rev 7, the waiver and every precheck passed to --restart" \
  '[ "$rc" = 0 ] && [ -e $L/transition_pending ] && [ ! -e $L/done ] && news && grep -q -- "--waiver dev/$S2 --expect-session dev/$S2 --aux-session 1793523702_49ba4271 --coverage-dir $SB/home/rv4_quality/coverage --window-min 4-9 --avoid 00:00-03:30 --min-free-bytes 8000000000" $SB/calls'
rm -rf $SB

echo "B: the package is not at its old pins -> STOP, nothing changed"
setup; echo "# x" >> $R/raw_replay.py; rc=$(inst)
check "exit 1, no change record, no restart" '[ "$rc" = 1 ] && [ ! -e $L/mutated ] && ! restarted'
rm -rf $SB

echo "C: a precheck fails under the lock -> the old files back, no restart"
setup; rc=$(FAKE_RC=3 inst)
check "exit 1, the old files, restored.ok, no restart_started" '[ "$rc" = 1 ] && olds && [ -e $L/restored.ok ] && [ ! -e $L/restart_started ]'
rm -rf $SB

echo "D: the new package does not import -> the old files back, no restart"
setup; echo "raise SystemExit(3)" >> $P/recorder_v4_proposed.py
(cd $P && sha256sum -b $FILES ref_meta_outcome.py rv4_aux.py test_rv4_aux.py > SHA256SUMS); pins; rc=$(inst)
check "exit 1, the old files, restored.ok, no restart" '[ "$rc" = 1 ] && olds && [ -e $L/restored.ok ] && ! restarted && grep -q "does not import" $L/stopped.txt'
rm -rf $SB

echo "E: G fails after the restart -> exit 2, rev 7 stays (no automatic rollback)"
setup; rc=$(FAKE_RC=2 inst)
check "exit 2, rev 7, not pending" '[ "$rc" = 2 ] && news && [ ! -e $L/transition_pending ]'
rm -rf $SB

echo "F: aux_mem_watch's lock is not obtained -> STOP, nothing changed"
setup; ( flock 7; sleep 4 ) 7>>$SB/var/auxwatch/.lock & sleep 0.3; rc=$(LW=1 inst); wait
check "exit 1, the old files, no change record" '[ "$rc" = 1 ] && olds && [ ! -e $L/mutated ] && ! restarted'
rm -rf $SB

echo "G: a signal during the install -> the old files back, no restart"
setup; echo 3 > $SB/kill_at; echo TERM > $SB/kill_sig; rc=$(inst)
check "exit 1, the old files, restored.ok, no restart" '[ "$rc" = 1 ] && olds && [ -e $L/restored.ok ] && ! restarted'
rm -rf $SB

echo "H: killed during the install -> --recover puts the old files back"
setup; echo 3 > $SB/kill_at; echo KILL > $SB/kill_sig; rc=$(inst); rm -f $SB/kill_at; rc2=$(inst --recover)
check "the kill left a change; --recover exit 0 with the old files, no restart" '[ "$rc" != 0 ] && [ "$rc2" = 0 ] && olds && ! restarted'
rm -rf $SB

echo "N1: a crash before any stage, the lifecycle unchanged -> restored"
setup; rc=$(FAKE_RC=1 inst)
check "exit 1, the old files, restored.ok, no --recover" '[ "$rc" = 1 ] && olds && [ -e $L/restored.ok ] && ! recovered'
rm -rf $SB

echo "N2: stop done, start failed, then a crash (#181-R4) -> no restore, --recover, the record kept"
setup; rc=$(FAKE_RC=1 FAKE_STAGES="stop_issued stopped stop_record start_issued started" FAKE_DOWN=1 FAKE_RECOVER_STARTS=1 inst)
check "exit 1, rev 7 kept, restart_started kept, --recover called, the main active again" \
  '[ "$rc" = 1 ] && news && [ -e $L/restart_started ] && [ ! -e $L/restored.ok ] && recovered && [ ! -e $SB/inactive ] && grep -q "FAULT" $SB/out.txt'
rm -rf $SB

echo "N3: a crash with no record but a changed lifecycle -> no restore"
setup; rc=$(FAKE_RC=1 FAKE_PID_CHANGE=1 inst)
check "exit 1, rev 7 kept, --recover called" '[ "$rc" = 1 ] && news && recovered && [ ! -e $L/restored.ok ]'
rm -rf $SB

echo "O: the new session does not name rev 7 -> exit 2"
setup; rc=$(FS="$(cat $SB/sources_old)" inst)
check "exit 2, not pending" '[ "$rc" = 2 ] && [ ! -e $L/transition_pending ] && grep -q "not rev 7" $SB/out.txt'
rm -rf $SB

echo "P: the new session not observed within 5 min -> exit 2"
setup; rc=$(FAKE_OBS=301 inst)
check "exit 2, not pending" '[ "$rc" = 2 ] && [ ! -e $L/transition_pending ] && grep -q "5 min" $SB/out.txt'
rm -rf $SB

echo "V: --verify: not written yet, then not ok, then ok"
setup; rc=$(inst); rc1=$(inst --verify); coverage unknown; rc2=$(inst --verify); coverage ok; rc3=$(inst --verify)
check "5 pending, 2 not ok, 0 done" '[ "$rc" = 0 ] && [ "$rc1" = 5 ] && [ "$rc2" = 2 ] && [ "$rc3" = 0 ] && [ -e $L/done ]'
rm -rf $SB

echo "K: --rollback after --verify -> rev6e back, one gated restart without the waiver"
setup; rc=$(inst); coverage ok; rcv=$(inst --verify); rcn=$(FS="$(cat $SB/sources_old)" inst --rollback)
check "exit 0, the old files, rolled_back.ok, no waiver on the rollback restart" \
  '[ "$rc" = 0 ] && [ "$rcv" = 0 ] && [ "$rcn" = 0 ] && olds && [ -e $L/rolled_back.ok ] && [ "$(grep -c -- --restart $SB/calls)" = 2 ] && [ "$(grep -c -- --waiver $SB/calls)" = 1 ]'
rm -rf $SB

echo "K2: --rollback while the verification is pending (#181r1-R4) -> rolled back, never marked done"
setup; rc=$(inst); rcn=$(FS="$(cat $SB/sources_old)" inst --rollback)
check "exit 0, the old files, rolled_back.ok, no done" \
  '[ "$rc" = 0 ] && [ "$rcn" = 0 ] && olds && [ -e $L/rolled_back.ok ] && [ ! -e $L/done ] && [ -e $L/transition_pending ]'
rm -rf $SB

echo "K3: --rollback after a failed verification -> rolled back, the failure evidence kept, no done"
setup; rc=$(inst); coverage unknown; rcv=$(inst --verify); rcn=$(FS="$(cat $SB/sources_old)" inst --rollback)
check "verify 2, rollback 0, verify.json kept, no done, --verify refused afterwards" \
  '[ "$rcv" = 2 ] && [ "$rcn" = 0 ] && olds && [ -e $L/verify.json ] && grep -q unknown $L/verify.json && [ ! -e $L/done ] && [ "$(inst --verify)" = 1 ]'
rm -rf $SB

RB() { echo $SB/home/rv4prod_records/install_main_rev7/rollbacks; }

echo "M: --rollback with a failed precheck -> rev 7 back, nothing restarted, the attempt resolved; --verify allowed"
setup; rc=$(inst); rcn=$(FAKE_RC=3 inst --rollback); coverage ok; rcv=$(inst --verify)
check "rollback 1, rev 7, attempt 1 nostop, then verify 0 and done" \
  '[ "$rcn" = 1 ] && news && [ ! -e $L/rolled_back.ok ] && [ -e $(RB)/1/nostop ] && [ "$rcv" = 0 ] && [ -e $L/done ]'
rm -rf $SB

echo "M2: repeated legitimate no-stop retries -> each its own resolved attempt; --verify allowed"
setup; rc=$(inst); r1=$(FAKE_RC=3 inst --rollback); r2=$(FAKE_RC=3 inst --rollback); coverage ok; rcv=$(inst --verify)
check "attempts 1 and 2 nostop, both reports kept, verify 0" \
  '[ "$r1" = 1 ] && [ "$r2" = 1 ] && [ -e $(RB)/1/nostop ] && [ -e $(RB)/2/nostop ] && [ -e $(RB)/1/restart.json ] && [ -e $(RB)/2/restart.json ] && [ "$rcv" = 0 ] && news'
rm -rf $SB

echo "R1a (#181r2-R1): rev6e started but its G failed -> --verify refuses even with ok coverage"
setup; rc=$(inst); rcn=$(FS="$(cat $SB/sources_old)" FAKE_RC=2 inst --rollback); coverage ok; rcv=$(inst --verify)
check "rollback 2, attempt 1 unresolved, verify 1, no done" \
  '[ "$rc" = 0 ] && [ "$rcn" = 2 ] && [ -e $(RB)/1/unresolved ] && [ ! -e $(RB)/1/nostop ] && [ "$rcv" = 1 ] && [ ! -e $L/done ] && grep -q "not resolved" $SB/out.txt'
rm -rf $SB

echo "R1b (#181r2-R1): the rollback is killed after its stop and start -> --verify refuses"
setup; rc=$(inst); rcn=$(FAKE_STAGES="stop_issued stopped stop_record start_issued started" FAKE_KILL_PARENT=1 inst --rollback)
coverage ok; rcv=$(inst --verify)
check "the rollback killed, attempt 1 without nostop, verify 1, no done" \
  '[ "$rc" = 0 ] && [ "$rcn" != 0 ] && [ -d $(RB)/1 ] && [ ! -e $(RB)/1/nostop ] && [ ! -e $L/rolled_back.ok ] && [ "$rcv" = 1 ] && [ ! -e $L/done ]'
rm -rf $SB

echo "R1c (#181r3-R1): exit 1 after a stop, a live replacement main -> rev6e files preserved, verify refused"
setup; rc=$(inst); rcn=$(FAKE_RC=1 FAKE_STAGES="stop_issued stopped" FAKE_PID_CHANGE=1 inst --rollback); coverage ok
rcv=$(inst --verify)
check "rollback 2, the rev6e files kept (not put back to rev 7), --recover called, no nostop, verify 1" \
  '[ "$rcn" = 2 ] && olds && recovered && [ -e $(RB)/1/unresolved ] && [ ! -e $(RB)/1/nostop ] && [ "$rcv" = 1 ] && [ ! -e $L/done ]'
rm -rf $SB

echo "R1d (#181r3-R1): exit 1 after a stop, the main down -> rev6e files preserved before and after recovery"
setup; rc=$(inst); rcn=$(FAKE_RC=1 FAKE_STAGES="stop_issued stopped" FAKE_DOWN=1 FAKE_RECOVER_STARTS=1 inst --rollback)
coverage ok; rcv=$(inst --verify)
check "rollback 2, rev6e kept, the main started by --recover, no nostop, verify 1" \
  '[ "$rcn" = 2 ] && olds && recovered && [ ! -e $SB/inactive ] && [ ! -e $(RB)/1/nostop ] && [ "$rcv" = 1 ]'
rm -rf $SB

echo "R2 (#181r3-R2): a retry after an unresolved attempt is refused; the earlier evidence stays"
setup; rc=$(inst); rcn=$(FAKE_RC=1 FAKE_STAGES="stop_issued stopped" FAKE_PID_CHANGE=1 inst --rollback)
r2=$(FAKE_RC=3 inst --rollback); coverage ok; rcv=$(inst --verify)
check "the retry exit 1 without a new attempt, attempt 1's report kept, verify 1, no done" \
  '[ "$rcn" = 2 ] && [ "$r2" = 1 ] && [ ! -e $(RB)/2 ] && [ -e $(RB)/1/restart.json ] && [ -e $(RB)/1/lifecycle_before ] && [ "$rcv" = 1 ] && [ ! -e $L/done ] && olds'
rm -rf $SB

echo "R2b (#181r3-R2): a second --rollback queued on the watch lock -> refused once the first rolled back"
setup; rc=$(inst)
( FS="$(cat $SB/sources_old)" FAKE_SLEEP=2 inst --rollback > $SB/rc_first ) & sleep 0.7
r2=$(FS="$(cat $SB/sources_old)" inst --rollback); wait
check "the first 0, the queued second 1, one rollback restart only" \
  '[ "$(cat $SB/rc_first)" = 0 ] && [ "$r2" = 1 ] && [ "$(grep -c -- --restart $SB/calls)" = 2 ] && [ ! -e $(RB)/2 ] && olds'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
