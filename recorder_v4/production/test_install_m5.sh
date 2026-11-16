#!/bin/bash
# Harness for install_m5.sh in a scratch tree with a stub systemctl (nothing real is installed, started or changed).
# Run as root on the box after the incoming files are in /home/ubuntu/rv4_m5_incoming:
#   sudo bash /home/ubuntu/rv4_m5_incoming/test_install_m5.sh
set -u
SRC=${SRC:-/home/ubuntu/rv4_m5_incoming}; REALMAIN=${REALMAIN:-/home/ubuntu/rv4}
REALSYNC=${REALSYNC:-/home/ubuntu/.config/gdrive/sync_rv4raw.sh}
T=$(mktemp -d /home/ubuntu/rv4_m5_test.XXXXXX); trap 'rm -rf "$T"' EXIT
pass=0; fail=0
ok() { if eval "$2"; then echo "PASS $1"; pass=$((pass+1)); else echo "FAIL $1  ($2)"; fail=$((fail+1)); fi; }
sha() { sha256sum "$1" | cut -c1-64; }

setup() {                     # setup CLOSURE_OFFSET_S  -> a fresh scratch tree
  rm -rf "$T/w"; mkdir -p "$T/w"/{incoming,main,records,soak,q,unitdir,gdrive}
  cp "$SRC"/{recorder_v4_proposed.py,raw_capture.py,ref_meta_outcome.py,book_poller.py,recorder_v4_m5.service,sync_rv4raw.sh,m5_windows.py} "$T/w/incoming/"
  cp "$REALMAIN"/{raw_capture.py,ref_meta_outcome.py,book_poller.py,recorder_v4_proposed.py} "$T/w/main/"
  cp "$REALSYNC" "$T/w/gdrive/sync_rv4raw.sh"; chown ubuntu:ubuntu "$T/w/gdrive/sync_rv4raw.sh"
  echo "guarded unit" > "$T/w/unitdir/recorder_v4.service"
  python3 -I -c 'import json,sys,time; json.dump({"slots": {"closure_from": int(time.time()) + int(sys.argv[2])}}, open(sys.argv[1], "w"))' \
    "$T/w/soak/soak_declaration_1.json" "$1"
  echo 0 > "$T/w/pidflip"
  cat > "$T/w/systemctl" <<EOF
#!/bin/bash
echo "\$*" >> "$T/w/systemctl.log"
case "\$*" in
  "show -p MainPID --value recorder_v4") if [ "\$(cat $T/w/pidflip)" = 2 ]; then echo 999; else echo 111; fi;;
  "show -p MainPID --value recorder_v4_aux") echo 222;;
  "enable --now recorder_v4_m5") [ "\$(cat $T/w/pidflip)" = 1 ] && echo 2 > "$T/w/pidflip"; exit 0;;
  *) exit 0;;
esac
EOF
  chmod +x "$T/w/systemctl"
}
run() {
  env HARNESS=1 I="$T/w/incoming" MAIN="$T/w/main" M5="$T/w/rv4m5" UNIT="$T/w/unitdir/recorder_v4_m5.service" \
    RAW="$T/w/raw/m5" SEAL="$T/w/seal/m5" SYNC="$T/w/gdrive/sync_rv4raw.sh" SYNC_LOCK="$T/w/gdrive/sync.lock" \
    Q="$T/w/q" L="$T/w/records" SOAK="$T/w/soak" SYSTEMCTL="$T/w/systemctl" LOCK_WAIT=5 START_WAIT=0 \
    GUARDED_OVERRIDE="$T/w/main/*.py $T/w/unitdir/recorder_v4.service" bash "$SRC/install_m5.sh" "$@" > "$T/w/out.txt" 2>&1
}
OLD=1e90f4ebfbb55a3e9c1bfaa9feb04771e89b62947ee16f5cfe3c782d0c393266
NEW=1b01e9f42c66cc7591cc48b2d341498519a56cc42525e5ea52fa3dfd8c6bf428
unchanged() { [ ! -e "$T/w/unitdir/recorder_v4_m5.service" ] && [ ! -e "$T/w/rv4m5" ] && [ "$(sha "$T/w/gdrive/sync_rv4raw.sh")" = $OLD ]; }

setup 3600; run --after-closure; rc=$?
ok "A soak not closed: refused, nothing changed" "[ $rc != 0 ] && unchanged && grep -q 'closes from' $T/w/out.txt"

setup -60; echo "# x" >> "$T/w/incoming/recorder_v4_proposed.py"; run --after-closure; rc=$?
ok "B incoming file off its pin: refused, nothing changed" "[ $rc != 0 ] && unchanged"

setup -60; echo "# x" >> "$T/w/main/raw_capture.py"; run --after-closure; rc=$?
ok "C main module differs: refused, nothing changed" "[ $rc != 0 ] && unchanged && grep -q 'm5 would run other code' $T/w/out.txt"

setup -60; run; rc=$?
ok "D no mode flag: refused" "[ $rc != 0 ] && unchanged"

setup -60; run --after-closure; rc=$?
ok "E happy path: installed, pinned, sync replaced" "[ $rc = 0 ] && [ -f $T/w/unitdir/recorder_v4_m5.service ] && [ \$(sha $T/w/rv4m5/recorder_v4_proposed.py) = 879573c5b59706070de0cf911ed2e77d8039528d24239d9e3624e70d3205b3f5 ] && [ \$(sha $T/w/gdrive/sync_rv4raw.sh) = $NEW ]"
ok "E2 directories and owners" "[ \$(stat -c %U $T/w/raw/m5) = rv4capture ] && [ \$(stat -c %U%a $T/w/seal/m5) = ubuntu775 ] && [ -f $T/w/q/m5_windows.py ] && [ \$(stat -c %U $T/w/gdrive/sync_rv4raw.sh) = ubuntu ]"
ok "E3 guard before == after, unit started" "cmp -s $T/w/records/guard_before.txt $T/w/records/guard_after.txt && grep -q 'enable --now recorder_v4_m5' $T/w/systemctl.log"
run --after-closure; rc=$?
ok "F second install refused (unit exists)" "[ $rc != 0 ] && grep -q 'exists already' $T/w/out.txt"
touch "$T/w/raw/m5/data.jsonl.gz" "$T/w/seal/m5/20261123.json"
run --rollback; rc=$?
ok "G rollback: unit and code gone, sync restored, data kept" "[ $rc = 0 ] && unchanged && [ -f $T/w/raw/m5/data.jsonl.gz ] && [ -f $T/w/seal/m5/20261123.json ] && [ -f $T/w/q/m5_windows.py ] && grep -q 'disable --now recorder_v4_m5' $T/w/systemctl.log"

setup -60; echo 1 > "$T/w/pidflip"; run --after-closure; rc=$?
ok "H main recorder PID changed during install: rolled back" "[ $rc != 0 ] && unchanged && grep -q 'rollback done' $T/w/out.txt"

setup -60; exec 6>>"$T/w/gdrive/sync.lock"; flock 6; run --after-closure; rc=$?; flock -u 6; exec 6>&-
ok "I sync lock held by an upload: rolled back, sync untouched" "[ $rc != 0 ] && [ \$(sha $T/w/gdrive/sync_rv4raw.sh) = $OLD ] && [ ! -e $T/w/unitdir/recorder_v4_m5.service ]"

echo "RESULT: $pass passed, $fail failed"
[ $fail = 0 ] && echo "ALL PASS"
