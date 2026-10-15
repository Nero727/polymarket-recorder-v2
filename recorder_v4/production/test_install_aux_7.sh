#!/bin/bash
# Offline harness for install_aux_7.sh (QMS #118r1 R1): runs the installer against a sandbox with stub sudo, systemctl,
# systemd-analyze, crontab, df and sleep, and checks the failure, restore and retry paths.  Seconds; no network.
# Run from recorder_v4/production:  bash test_install_aux_7.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd); PKG=$HERE/../package
# install_aux_7.sh is pinned to the stage 1a package (installed 2026-10-15 15:44 UTC); later packages cannot pass it.
if [ "$(sha256sum $PKG/SHA256SUMS | cut -c1-64)" != a27fd6c81d2ff4dae31ab01a872bdc588190f532cdf413cc4664d58953e439e4 ]; then
  echo "SKIP: the package is no longer stage 1a (check out cee9b76 to rerun this harness)"; exit 0
fi
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }

setup() {                                       # a fresh sandbox in $SB with stubs on PATH
  SB=$(mktemp -d); export SB
  mkdir -p $SB/bin $SB/home/rv4_7_incoming/package/reference_v3 $SB/home/rv4_7_incoming/production \
    $SB/home/.config/gdrive $SB/home/rv4_quality $SB/home/rv4prod_records $SB/usr $SB/etc $SB/srv/raw/second/session_X
  (cd $PKG && for f in $(awk '{print $2}' SHA256SUMS | tr -d '*') SHA256SUMS; do cp "$f" "$SB/home/rv4_7_incoming/package/$f"; done)
  for f in recorder_v4_aux.service rv4prod_watch.py sync_rv4raw.sh bin_continuity.py continuity_hourly.sh; do
    cp $HERE/$f $SB/home/rv4_7_incoming/production/$f
  done
  echo "OLD WATCH" > $SB/usr/rv4prod_watch.py
  echo "OLD SYNC" > $SB/home/.config/gdrive/sync_rv4raw.sh; chmod 755 $SB/home/.config/gdrive/sync_rv4raw.sh
  echo "7 * * * * timing" > $SB/crontab
  python - "$PKG/SHA256SUMS" "$SB/srv/raw/second/session_X/session_manifest.json" <<'PY'
import json, sys
pins = {l.split()[1].lstrip("*"): l.split()[0] for l in open(sys.argv[1])}
src = {n: pins[n] for n in ("recorder_v4_proposed.py", "raw_capture.py")}
json.dump({"sources_sha256": src, "aux": {"source_sha256": pins["rv4_aux.py"], "stage": 1,
           "components": {"binance_trades": True}}}, open(sys.argv[2], "w"))
PY
  cat > $SB/bin/sudo <<'EOF'
#!/bin/bash
args=(); skip=0
for a in "$@"; do
  if [ $skip = 1 ]; then skip=0; continue; fi
  case "$a" in -o|-g) skip=1; continue;; esac
  args+=("$a")
done
if [ -n "${BACKUP_FAIL:-}" ] && [ "${args[0]}" = cp ] && [ "${args[2]}" = "$BACKUP_FAIL" ]; then
  echo "PART" > "${args[3]}"; exit 1                          # a partial copy, then a failure
fi
exec "${args[@]}"
EOF
  cat > $SB/bin/systemctl <<'EOF'
#!/bin/bash
case "$1" in
  show) if [[ "$*" == *InvocationID* ]]; then echo inv-1
        else printf 'ActiveState=active\nSubState=running\nNRestarts=0\nExecMainStartTimestamp=x\n'; fi;;
  is-active) echo active;;
  cat) [ -e "$SB/etc/recorder_v4_aux.service" ];;
  enable) echo "$*" >> "$SB/systemctl.log"; exit ${ENABLE_RC:-0};;
  *) echo "$*" >> "$SB/systemctl.log";;
esac
EOF
  cat > $SB/bin/crontab <<'EOF'
#!/bin/bash
if [ "$1" = -l ]; then
  n=$(( $(cat "$SB/crontab_l_count" 2>/dev/null || echo 0) + 1 )); echo $n > "$SB/crontab_l_count"
  [ -z "${CRONTAB_L_FAIL:-}" ] || exit 1
  [ -z "${CRONTAB_L_FAIL_FROM:-}" ] || [ $n -lt $CRONTAB_L_FAIL_FROM ] || exit 1
  cat "$SB/crontab"
elif [ "$1" = - ]; then cat > "$SB/crontab.new" && mv "$SB/crontab.new" "$SB/crontab"
else cp "$1" "$SB/crontab"; fi
EOF
  printf '#!/bin/bash\nexit 0\n' > $SB/bin/systemd-analyze
  printf '#!/bin/bash\nexit 0\n' > $SB/bin/sleep
  printf '#!/bin/bash\necho Avail; echo 20000000000\n' > $SB/bin/df
  printf '#!/bin/bash\nexec python "$@"\n' > $SB/bin/python3
  chmod +x $SB/bin/*
  sed -e "s#/home/ubuntu#$SB/home#g" -e "s#/usr/local/lib/rv4prod#$SB/usr#g" -e "s#/etc/systemd/system#$SB/etc#g" \
      -e "s#/srv/rv4prod/raw#$SB/srv/raw#g" -e "s#mkdir -p -m 700#mkdir -p#" -e "s#mkdir -m 755#mkdir#" \
      $HERE/install_aux_7.sh > $SB/install.sh                    # (NTFS under Git Bash cannot take mkdir -m)
}
inst() { PATH=$SB/bin:$PATH bash $SB/install.sh > $SB/out.txt 2>&1; echo $?; }
L() { echo $SB/home/rv4prod_records/install_aux_7; }

echo "A: the aux start fails -> every recorded change is undone"
setup
rc=$(ENABLE_RC=1 inst)
check "exit 1" '[ "$rc" = 1 ]'
check "watchdog restored" '[ "$(cat $SB/usr/rv4prod_watch.py)" = "OLD WATCH" ]'
check "sync restored with its mode" '[ "$(cat $SB/home/.config/gdrive/sync_rv4raw.sh)" = "OLD SYNC" ]'
check "new continuity tools moved into the records" '[ ! -e $SB/home/rv4_quality/bin_continuity.py ] && [ -e $(L)/bincont.added_by_run ]'
check "aux unit moved into the records" '[ ! -e $SB/etc/recorder_v4_aux.service ] && [ -e $(L)/unit.added_by_run ]'
check "aux disabled" 'grep -q "disable --now recorder_v4_aux.service" $SB/systemctl.log'
check "crontab unchanged" '[ "$(cat $SB/crontab)" = "7 * * * * timing" ]'
check "restored.ok" '[ -e $(L)/restored.ok ]'

echo "B: a rerun after A moves the records aside and completes"
rc=$(inst)
check "exit 0" '[ "$rc" = 0 ]'
check "records of A kept" 'ls -d $(L).failed_* > /dev/null 2>&1'
check "done" '[ -e $(L)/done ]'
check "watchdog is rev 7" 'cmp -s $SB/usr/rv4prod_watch.py $HERE/rv4prod_watch.py'
check "cron line once" '[ "$(grep -c continuity_hourly $SB/crontab)" = 1 ] && grep -q "^7 \* \* \* \* timing" $SB/crontab'
check "rv4_7 verifies" '(cd $SB/home/rv4_7 && sha256sum -c --quiet SHA256SUMS)'
rm -rf $SB

echo "C: the sync backup fails after a partial copy -> only the watchdog is undone"
setup
rc=$(BACKUP_FAIL=$SB/home/.config/gdrive/sync_rv4raw.sh inst)
check "exit 1" '[ "$rc" = 1 ]'
check "watchdog restored" '[ "$(cat $SB/usr/rv4prod_watch.py)" = "OLD WATCH" ]'
check "sync untouched" '[ "$(cat $SB/home/.config/gdrive/sync_rv4raw.sh)" = "OLD SYNC" ]'
check "the partial copy is not a backup" '[ ! -e $(L)/sync.before ] && [ "$(cat $(L)/mutated)" = watch ]'
check "restored.ok" '[ -e $(L)/restored.ok ]'
rm -rf $SB

echo "D: the crontab backup fails at the last step -> all earlier changes undone"
setup
rc=$(CRONTAB_L_FAIL=1 inst)
check "exit 1" '[ "$rc" = 1 ]'
check "watchdog and sync restored" '[ "$(cat $SB/usr/rv4prod_watch.py)" = "OLD WATCH" ] && [ "$(cat $SB/home/.config/gdrive/sync_rv4raw.sh)" = "OLD SYNC" ]'
check "aux disabled and unit moved" 'grep -q "disable --now" $SB/systemctl.log && [ ! -e $SB/etc/recorder_v4_aux.service ]'
check "crontab unchanged" '[ "$(cat $SB/crontab)" = "7 * * * * timing" ]'
check "restored.ok" '[ -e $(L)/restored.ok ]'
rm -rf $SB

echo "F: every crontab read after the backup fails -> existing cron lines are never lost"
setup
rc=$(CRONTAB_L_FAIL_FROM=3 inst)
check "exit 1" '[ "$rc" = 1 ]'
check "the candidate kept the existing line" 'grep -qx "7 \* \* \* \* timing" $(L)/crontab.new'
check "crontab restored to the original" '[ "$(cat $SB/crontab)" = "7 * * * * timing" ]'
check "everything else undone" '[ "$(cat $SB/usr/rv4prod_watch.py)" = "OLD WATCH" ] && [ ! -e $SB/etc/recorder_v4_aux.service ]'
check "restored.ok" '[ -e $(L)/restored.ok ]'
rm -rf $SB

echo "E: an unknown leftover record directory = STOP, nothing changed"
setup
mkdir -p $(L)
rc=$(inst)
check "exit 1 and watchdog untouched" '[ "$rc" = 1 ] && [ "$(cat $SB/usr/rv4prod_watch.py)" = "OLD WATCH" ]'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
