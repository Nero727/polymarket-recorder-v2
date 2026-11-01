#!/bin/bash
# Offline harness for install_main_rev7.sh (QMS #180r1 E0) in a sandbox with the REAL flock: paths, pins and root-only
# steps set by sed; systemctl, `install` and stop_evidence.py stubbed.  The stub stop_evidence.py writes the report
# of a chosen outcome (FAKE_RC) and, on success, the new session's manifest.
# Cases: A success; B the package not at its old pins; C a failed precheck (rc 3); D the new package does not import;
# E G failed after the restart (rc 2); F aux_mem_watch's lock not obtained; G a signal during the install; H a kill
# during the install, then --recover; K --rollback; M --rollback with a failed precheck; N stop_evidence.py failing
# before (restored) and after (not restored) a restart; O the new session not naming rev 7.
# Linux (the box): bash test_install_main_rev7.sh, beside install_main_rev7.sh.
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
FILES="make_v4.py raw_replay.py test_recorder_v4.py book_poller.py raw_capture.py recorder_v4_proposed.py"
S2=1792650853_838b93e3
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
sha() { sha256sum "$1" | cut -c1-64; }
setup() {
  SB=$(mktemp -d); export SB
  R=$SB/home/rv4; P=$SB/home/rv4_7b; L=$SB/home/rv4prod_records/install_main_rev7
  mkdir -p $R/.venv/bin $P $SB/bin $SB/lib $SB/var/auxwatch $SB/var/sb $SB/var/stopev $SB/raw/dev/session_$S2 \
    $SB/cron.d $SB/home/rv4prod_records
  ln -s "$(command -v python3)" $R/.venv/bin/python
  for f in $FILES; do echo "# old $f" > $R/$f; echo "# new $f" > $P/$f; done
  echo "STOP_FEED_S = 10.0" >> $P/recorder_v4_proposed.py
  echo "# ref" | tee $R/ref_meta_outcome.py > $P/ref_meta_outcome.py
  echo "# aux" > $P/rv4_aux.py; echo "# aux test" > $P/test_rv4_aux.py
  (cd $R && sha256sum -b $FILES ref_meta_outcome.py > SHA256SUMS)
  (cd $P && sha256sum -b $FILES ref_meta_outcome.py rv4_aux.py test_rv4_aux.py > SHA256SUMS)
  echo '{"format":2,"units":{"recorder_v4":{"status":"observed","pid":5,"start_ticks":1,"sessions":["dev/session_'$S2'"]},"recorder_v4_aux":{"status":"observed","pid":6,"start_ticks":2,"sessions":["second/session_1793523702_49ba4271"]}}}' \
    > $SB/var/sb/session_boot_20261101.jsonl
  echo '{"t":1}' > $SB/var/stopev/lifecycle_20261101.jsonl
  echo "* * * * * root x" > $SB/cron.d/rv4-stop-evidence
  echo inv-old > $SB/inv
  cat > $SB/lib/stop_evidence.py <<'EOF'
import json, os, sys
sb = os.environ["SB"]
open(sb + "/calls", "a").write(" ".join(sys.argv[1:]) + "\n")
rc = int(os.environ.get("FAKE_RC", "0"))
rep = sys.argv[sys.argv.index("--report") + 1]
new = "1793700000_bbbb0001"
if rc in (0, 2, 4) or os.environ.get("FAKE_RESTARTED"):
    open(sb + "/inv", "w").write("inv-new\n")
if rc == 0:
    d = sb + "/raw/dev/session_" + new
    os.makedirs(d, exist_ok=True)
    src = json.loads(os.environ["FAKE_SOURCES"])
    json.dump({"sources_sha256": src}, open(d + "/session_manifest.json", "w"))
json.dump({"new_session": new, "rc": rc}, open(rep, "w"))
sys.exit(rc)
EOF
  cat > $SB/bin/systemctl <<'EOF'
#!/bin/bash
case "$1" in
  is-active) [ ! -e $SB/inactive ];;
  show) cat $SB/inv;;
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
  python3 -c "import json, os, sys; import hashlib
h = lambda p: hashlib.sha256(open(p, 'rb').read()).hexdigest()
d = sys.argv[1]
m = {f: h(d + '/home/rv4/' + f) for f in ('recorder_v4_proposed.py', 'raw_capture.py', 'book_poller.py', 'ref_meta_outcome.py')}
json.dump({'sources_sha256': m}, open(d + '/raw/dev/session_$S2/session_manifest.json', 'w'))
n = {f: h(d + '/home/rv4_7b/' + f) for f in ('recorder_v4_proposed.py', 'raw_capture.py', 'book_poller.py', 'ref_meta_outcome.py')}
open(d + '/sources_new', 'w').write(json.dumps(n)); open(d + '/sources_old', 'w').write(json.dumps(m))" $SB
}
pins() {                                # the installer with the sandbox's paths and the files' pins
  python3 - $HERE/install_main_rev7.sh $SB <<'EOF'
import sys, re, hashlib, pathlib
src, sb = pathlib.Path(sys.argv[1]), sys.argv[2]
s = src.read_text()
for a, b in (("/home/ubuntu", f"{sb}/home"), ("/var/lib/rv4_auxwatch", f"{sb}/var/auxwatch"),
             ("/var/lib/rv4_sessionboot", f"{sb}/var/sb"), ("/var/lib/rv4_stopev", f"{sb}/var/stopev"),
             ("/usr/local/lib/rv4prod", f"{sb}/lib"), ("/srv/rv4prod/raw", f"{sb}/raw"), ("/etc/cron.d", f"{sb}/cron.d"),
             ('[ "$(id -u)" = 0 ]', "true"), ("install -m 644 -o ubuntu -g ubuntu", "install -m 644"),
             ("chown ubuntu:ubuntu", "true")):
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
inst() { PATH=$SB/bin:$PATH LOCK_WAIT=${LW:-20} FAKE_SOURCES=${FS:-$(cat $SB/sources_new)} bash $SB/install.sh "$@" \
           > $SB/out.txt 2>&1; echo $?; }
olds() { for f in $FILES; do [ "$(cat $R/$f)" = "# old $f" ] || return 1; done; (cd $R && sha256sum -c --quiet SHA256SUMS); }
news() { for f in $FILES; do cmp -s $P/$f $R/$f || return 1; done; ! grep -q rv4_aux $R/SHA256SUMS \
           && (cd $R && sha256sum -c --quiet --strict SHA256SUMS); }
restarted() { [ -e $SB/calls ] && grep -q -- "--restart recorder_v4" $SB/calls; }

echo "A: success"
setup; rc=$(inst)
check "exit 0, done, rev 7 installed, the waiver and every precheck passed to --restart" \
  '[ "$rc" = 0 ] && [ -e $L/done ] && news && grep -q -- "--waiver dev/$S2 --expect-session dev/$S2 --aux-session 1793523702_49ba4271 --window-min 4-9 --avoid 00:00-03:30 --min-free-bytes 8000000000" $SB/calls'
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
(cd $P && sha256sum -b $FILES ref_meta_outcome.py rv4_aux.py test_rv4_aux.py > SHA256SUMS); pins
rc=$(inst)
check "exit 1, the old files, restored.ok, no restart" '[ "$rc" = 1 ] && olds && [ -e $L/restored.ok ] && ! restarted && grep -q "does not import" $L/stopped.txt'
rm -rf $SB

echo "E: G fails after the restart -> exit 2, rev 7 stays (no automatic rollback)"
setup; rc=$(FAKE_RC=2 inst)
check "exit 2, rev 7, not done" '[ "$rc" = 2 ] && news && [ ! -e $L/done ]'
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

echo "K: --rollback after a success -> rev6e back, one gated restart without the waiver"
setup; rc=$(inst); rc2=$(FS="$(cat $SB/sources_old)" inst --rollback)
check "exit 0 twice, the old files, rolled_back.ok, no waiver on the rollback restart" \
  '[ "$rc" = 0 ] && [ "$rc2" = 0 ] && olds && [ -e $L/rolled_back.ok ] && [ "$(grep -c -- --restart $SB/calls)" = 2 ] && [ "$(grep -c -- --waiver $SB/calls)" = 1 ]'
rm -rf $SB

echo "M: --rollback with a failed precheck -> rev 7 back, nothing restarted"
setup; rc=$(inst); rc2=$(FAKE_RC=3 inst --rollback)
check "exit 1, rev 7, not rolled back" '[ "$rc" = 0 ] && [ "$rc2" = 1 ] && news && [ ! -e $L/rolled_back.ok ]'
rm -rf $SB

echo "N: stop_evidence.py fails before a restart -> restored; after one -> not restored"
setup; rc=$(FAKE_RC=1 inst)
check "exit 1, the old files (the invocation did not change)" '[ "$rc" = 1 ] && olds && [ -e $L/restored.ok ]'
rm -rf $SB
setup; rc=$(FAKE_RC=1 FAKE_RESTARTED=1 inst)
check "exit 1, rev 7 kept, FAULT reported" '[ "$rc" = 1 ] && news && grep -q "FAULT" $SB/out.txt'
rm -rf $SB

echo "O: the new session does not name rev 7 -> exit 2"
setup; rc=$(FS="$(cat $SB/sources_old)" inst)
check "exit 2, not done" '[ "$rc" = 2 ] && [ ! -e $L/done ] && grep -q "not rev 7" $SB/out.txt'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
