#!/bin/bash
# Harness for install_m5.sh (revised after QMS #194) in a scratch tree with a stub systemctl: nothing real is
# installed, started or changed.  Run as root on the box after the incoming files are in /home/ubuntu/rv4_m5_incoming:
#   sudo bash /home/ubuntu/rv4_m5_incoming/test_install_m5.sh
set -u
SRC=${SRC:-/home/ubuntu/rv4_m5_incoming}; REALMAIN=${REALMAIN:-/home/ubuntu/rv4}
REALSYNC=${REALSYNC:-/home/ubuntu/.config/gdrive/sync_rv4raw.sh}
T=$(mktemp -d /home/ubuntu/rv4_m5_test.XXXXXX); trap 'rm -rf "$T"' EXIT
pass=0; fail=0
ok() { if eval "$2"; then echo "PASS $1"; pass=$((pass+1)); else echo "FAIL $1  ($2)"; sed 's/^/    /' "$T/w/out.txt"; fail=$((fail+1)); fi; }
sha() { sha256sum "$1" | cut -c1-64; }
OLD=1e90f4ebfbb55a3e9c1bfaa9feb04771e89b62947ee16f5cfe3c782d0c393266
NEW=1b01e9f42c66cc7591cc48b2d341498519a56cc42525e5ea52fa3dfd8c6bf428
ID=e484d5b9a19e0000000000000000000000000000000000000000000000000000

setup() {   # setup CLOSURE_OFFSET_S CERT(yes|no|wrongid|notcert) -> a fresh scratch tree
  rm -rf "$T/w"; mkdir -p "$T/w"/{incoming,main,records,soak,q,units,gdrive,state,guard,crond}
  cp "$SRC"/{recorder_v4_proposed.py,raw_capture.py,ref_meta_outcome.py,book_poller.py,recorder_v4_m5.service,sync_rv4raw.sh,m5_windows.py,m5_diskguard.py,rv4-m5-diskguard} "$T/w/incoming/"
  cp "$REALMAIN"/{raw_capture.py,ref_meta_outcome.py,book_poller.py,recorder_v4_proposed.py,SHA256SUMS} "$T/w/main/"
  cp "$REALSYNC" "$T/w/gdrive/sync_rv4raw.sh"; chown ubuntu:ubuntu "$T/w/gdrive/sync_rv4raw.sh"
  for u in recorder_v4 recorder_v4_aux; do echo "unit $u" > "$T/w/units/$u.service"; echo "dropin $u" > "$T/w/units/$u-50.conf"; done
  python3 -I - "$T/w/soak" "$1" "$2" "$ID" <<'PY'
import json, os, sys, time
soak, off, cert, ident = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4]
t0 = 1794758400
json.dump({"t0": t0, "slots": {"closure_from": int(time.time()) + off}, "configuration": {"identity": ident}},
          open(os.path.join(soak, f"soak_declaration_{t0}.json"), "w"))
if cert != "no":
    c = {"t0": t0 if cert != "stalet0" else 1794182400, "identity": ident if cert != "wrongid" else "0" * 64,
         "verdict": "certified" if cert != "notcert" else "revise", "certificate": "QMS #test"}
    json.dump(c, open(os.path.join(soak, f"certificate_{t0}.json"), "w"))
PY
  echo 111 > "$T/w/state/main_pid"; echo 222 > "$T/w/state/aux_pid"; echo 0 > "$T/w/state/m5_active"
  echo 0 > "$T/w/state/flip_on_enable"; echo 1 > "$T/w/state/m5_stops"; echo 0 > "$T/w/state/m5_qfail"
  echo 0 > "$T/w/state/dp_fail"; echo active > "$T/w/state/main_state"; echo active > "$T/w/state/aux_state"
  cat > "$T/w/systemctl" <<EOF
#!/bin/bash
S=$T/w/state; U=$T/w/units
echo "\$*" >> $T/w/systemctl.log
case "\$*" in
  *recorder_v4_m5) [ "\$(cat \$S/m5_qfail)" = 1 ] && [ "\${1:-}" != enable ] && exit 1;;
esac
case "\$*" in
  "show -p MainPID --value recorder_v4") cat \$S/main_pid;;
  "show -p MainPID --value recorder_v4_aux") cat \$S/aux_pid;;
  "show -p ActiveState --value recorder_v4") cat \$S/main_state;;
  "show -p ActiveState --value recorder_v4_aux") cat \$S/aux_state;;
  "show -p MainPID --value recorder_v4_m5") [ "\$(cat \$S/m5_active)" = 1 ] && echo 4242 || echo 0;;
  "show -p ActiveState --value recorder_v4_m5") [ "\$(cat \$S/m5_active)" = 1 ] && echo active || echo inactive;;
  "show -p LoadState --value recorder_v4_m5") [ -e $T/w/unitdir_m5.service ] && echo loaded || echo not-found;;
  "show -p FragmentPath --value recorder_v4") echo \$U/recorder_v4.service;;
  "show -p FragmentPath --value recorder_v4_aux") echo \$U/recorder_v4_aux.service;;
  "show -p DropInPaths --value recorder_v4") [ "\$(cat \$S/dp_fail)" = 1 ] && exit 1; echo \$U/recorder_v4-50.conf;;
  "show -p DropInPaths --value recorder_v4_aux") echo \$U/recorder_v4_aux-50.conf;;
  "enable --now recorder_v4_m5") echo 1 > \$S/m5_active; [ "\$(cat \$S/flip_on_enable)" = 1 ] && echo 999 > \$S/main_pid; exit 0;;
  "disable --now recorder_v4_m5") [ "\$(cat \$S/m5_stops)" = 1 ] && echo 0 > \$S/m5_active; exit 0;;
  "is-active --quiet recorder_v4_m5") [ "\$(cat \$S/m5_active)" = 1 ];;
  *) exit 0;;
esac
EOF
  chmod +x "$T/w/systemctl"
}
run() {
  env HARNESS=1 I="$T/w/incoming" MAIN="$T/w/main" M5="$T/w/rv4m5" UNIT="$T/w/unitdir_m5.service" \
    RAW="$T/w/raw/m5" SEAL="$T/w/seal/m5" SYNC="$T/w/gdrive/sync_rv4raw.sh" SYNC_LOCK="$T/w/gdrive/sync.lock" \
    Q="$T/w/q" L="$T/w/records" SOAK="$T/w/soak" SYSTEMCTL="$T/w/systemctl" LOCK_WAIT=5 START_WAIT=0 \
    GUARD_PY="$T/w/guard/m5_diskguard.py" GUARD_CRON="$T/w/crond/rv4-m5-diskguard" \
    bash "$SRC/install_m5.sh" "$@" > "$T/w/out.txt" 2>&1
}
unchanged() { [ ! -e "$T/w/unitdir_m5.service" ] && [ ! -e "$T/w/rv4m5" ] && [ "$(sha "$T/w/gdrive/sync_rv4raw.sh")" = $OLD ] \
  && [ ! -e "$T/w/guard/m5_diskguard.py" ] && [ ! -e "$T/w/crond/rv4-m5-diskguard" ]; }
stopped_both() { echo 0 > "$T/w/state/main_pid"; echo 0 > "$T/w/state/aux_pid"; echo inactive > "$T/w/state/main_state"; echo inactive > "$T/w/state/aux_state"; }

setup -60 yes; rm "$T/w/soak"/*.json; run --after-certificate; rc=$?
ok "A1 no declaration: refused, nothing changed" "[ $rc != 0 ] && unchanged && grep -q 'no soak declaration' $T/w/out.txt"
setup 3600 yes; run --after-certificate; rc=$?
ok "A2 soak not closed: refused" "[ $rc != 0 ] && unchanged && grep -q 'closes from' $T/w/out.txt"
setup -60 no; run --after-certificate; rc=$?
ok "A3 no certificate record: refused" "[ $rc != 0 ] && unchanged && grep -q 'no certificate record' $T/w/out.txt"
setup -60 wrongid; run --after-certificate; rc=$?
ok "A4 certificate of another identity: refused" "[ $rc != 0 ] && unchanged && grep -q 'is not the declaration' $T/w/out.txt"
setup -60 notcert; run --after-certificate; rc=$?
ok "A5 verdict not certified: refused" "[ $rc != 0 ] && unchanged && grep -q 'does not start with' $T/w/out.txt"
setup -60 yes; run; rc=$?
ok "A6 no mode flag: refused" "[ $rc != 0 ] && unchanged"
setup -60 stalet0; run --after-certificate; rc=$?
ok "A7 certificate of another interval (same identity): refused" "[ $rc != 0 ] && unchanged && grep -q 'certificate t0' $T/w/out.txt"

setup -60 yes; echo "# x" >> "$T/w/incoming/recorder_v4_proposed.py"; run --after-certificate; rc=$?
ok "B incoming file off its pin: refused" "[ $rc != 0 ] && unchanged"
setup -60 yes; echo "# x" >> "$T/w/main/raw_capture.py"; run --after-certificate; rc=$?
ok "C main module differs: refused" "[ $rc != 0 ] && unchanged && grep -q 'm5 would run other code' $T/w/out.txt"
setup -60 yes; rm "$T/w/units/recorder_v4_aux-50.conf"; run --after-certificate; rc=$?
ok "D2 missing effective drop-in: refused" "[ $rc != 0 ] && unchanged && grep -q 'cannot read' $T/w/out.txt"
setup -60 yes; echo 0 > "$T/w/state/aux_pid"; run --after-certificate; rc=$?
ok "D3 aux recorder not running: refused" "[ $rc != 0 ] && unchanged && grep -q 'is not running' $T/w/out.txt"
setup -60 yes; echo 1 > "$T/w/state/dp_fail"; run --after-certificate; rc=$?
ok "D4 DropInPaths query fails: refused" "[ $rc != 0 ] && unchanged && grep -q 'DropInPaths query' $T/w/out.txt"

setup -60 yes; run --after-certificate; rc=$?
ok "E1 happy path: installed, pinned, sync replaced" "[ $rc = 0 ] && [ -f $T/w/unitdir_m5.service ] && [ \$(sha $T/w/rv4m5/recorder_v4_proposed.py) = 879573c5b59706070de0cf911ed2e77d8039528d24239d9e3624e70d3205b3f5 ] && [ \$(sha $T/w/gdrive/sync_rv4raw.sh) = $NEW ]"
ok "E2 directories and owners" "[ \$(stat -c %U $T/w/raw/m5) = rv4capture ] && [ \$(stat -c %U%a $T/w/seal/m5) = ubuntu775 ] && [ -f $T/w/q/m5_windows.py ] && [ \$(stat -c %U $T/w/gdrive/sync_rv4raw.sh) = ubuntu ]"
ok "E4 disk guard installed as root 644 before the start" "[ \$(stat -c %U%a $T/w/guard/m5_diskguard.py) = root644 ] && [ \$(stat -c %U%a $T/w/crond/rv4-m5-diskguard) = root644 ] && [ \$(sha $T/w/crond/rv4-m5-diskguard) = \$(sha $SRC/rv4-m5-diskguard) ]"
ok "E3 guard before == after (fragments, drop-ins, code, PIDs)" "cmp -s $T/w/records/guard_before.txt $T/w/records/guard_after.txt && [ \$(grep -c . $T/w/records/guard_after.txt) -ge 11 ] && grep -q 'gate ok' $T/w/out.txt"
run --after-certificate; rc=$?
ok "F second install refused (unit exists)" "[ $rc != 0 ] && grep -q 'exists already' $T/w/out.txt"
touch "$T/w/raw/m5/data.jsonl.gz" "$T/w/seal/m5/20261123.json"
run --rollback; rc=$?
ok "G rollback: m5 stopped first, unit and code gone, sync restored, data kept" "[ $rc = 0 ] && unchanged && [ -f $T/w/raw/m5/data.jsonl.gz ] && [ -f $T/w/seal/m5/20261123.json ] && [ -f $T/w/q/m5_windows.py ] && grep -q 'rollback done' $T/w/out.txt"

setup -60 yes; echo 1 > "$T/w/state/flip_on_enable"; run --after-certificate; rc=$?
ok "H main PID changed during the install: INCIDENT, m5 removed, exit 2" "[ $rc = 2 ] && unchanged && grep -q 'INCIDENT' $T/w/out.txt && grep -q 'NOT undone' $T/w/out.txt"

setup -60 yes; exec 6>>"$T/w/gdrive/sync.lock"; flock 6; run --after-certificate; rc=$?; flock -u 6; exec 6>&-
ok "I sync lock held by an upload: rolled back, sync untouched" "[ $rc != 0 ] && [ \$(sha $T/w/gdrive/sync_rv4raw.sh) = $OLD ] && [ ! -e $T/w/unitdir_m5.service ]"

setup -60 yes; run --after-certificate; echo 0 > "$T/w/state/m5_stops"; run --rollback; rc=$?
ok "K rollback while m5 does not stop: ROLLBACK INCOMPLETE, unit and code kept" "[ $rc != 0 ] && grep -q 'ROLLBACK INCOMPLETE' $T/w/out.txt && [ -e $T/w/unitdir_m5.service ] && [ -e $T/w/rv4m5 ]"

setup -60 yes; run --after-certificate; echo 1 > "$T/w/state/m5_qfail"; run --rollback; rc=$?
ok "K2 running m5 whose stop, state and PID queries fail: ROLLBACK INCOMPLETE, unit and code kept" "[ $rc != 0 ] && grep -q 'not positively stopped' $T/w/out.txt && [ -e $T/w/unitdir_m5.service ] && [ -e $T/w/rv4m5 ]"

setup -60 yes; run --rollback; rc=$?
ok "K3 rollback with no m5 ever installed: done, nothing else touched" "[ $rc = 0 ] && unchanged && grep -q 'rollback done' $T/w/out.txt && ! grep -q 'disable --now' $T/w/systemctl.log"

# ---- operator go (2026-12-04): no certificate; main and aux may be known stopped and must stay so
setup -60 no; rm "$T/w/soak"/*.json; stopped_both; run --operator-go; rc=$?
ok "O1 operator go, no declaration, main+aux stopped: installed, gate skipped, guard records both stopped" "[ $rc = 0 ] && [ -f $T/w/unitdir_m5.service ] && [ -f $T/w/guard/m5_diskguard.py ] && grep -q 'gate skipped' $T/w/out.txt && grep -q 'pid recorder_v4 0 inactive' $T/w/records/guard_after.txt && grep -q 'pid recorder_v4_aux 0 inactive' $T/w/records/guard_after.txt && cmp -s $T/w/records/guard_before.txt $T/w/records/guard_after.txt"
touch "$T/w/raw/m5/data.jsonl.gz"; run --rollback; rc=$?
ok "O2 rollback after an operator-go install: unit, code and disk guard gone, data kept" "[ $rc = 0 ] && unchanged && [ -f $T/w/raw/m5/data.jsonl.gz ]"
setup -60 no; stopped_both; echo 1 > "$T/w/state/flip_on_enable"; run --operator-go; rc=$?
ok "O3 operator go, main starts during the install: INCIDENT, m5 and guard removed, exit 2" "[ $rc = 2 ] && unchanged && grep -q 'INCIDENT' $T/w/out.txt"
setup -60 no; stopped_both; echo activating > "$T/w/state/main_state"; run --operator-go; rc=$?
ok "O4 operator go, main MainPID 0 but not known stopped: refused, nothing changed" "[ $rc != 0 ] && unchanged && grep -q \"ActiveState 'activating'\" $T/w/out.txt"
setup -60 no; stopped_both; run --after-certificate; rc=$?
ok "O5 certificate mode is unchanged: stopped recorders and no certificate refuse" "[ $rc != 0 ] && unchanged"
setup -60 no; stopped_both; touch "$T/w/crond/rv4-m5-diskguard"; run --operator-go; rc=$?
ok "O6 a disk guard already present: refused" "[ $rc != 0 ] && grep -q 'disk guard exists already' $T/w/out.txt && [ ! -e $T/w/unitdir_m5.service ]"

echo "RESULT: $pass passed, $fail failed"
[ $fail = 0 ] && echo "ALL PASS"
