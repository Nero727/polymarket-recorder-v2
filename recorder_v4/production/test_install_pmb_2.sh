#!/bin/bash
# Offline harness for install_pmb_2.sh (QMS #120): runs the installer against a sandbox with stub sudo, systemctl,
# systemd-analyze, crontab, df and sleep, and checks the success, failure, restore and retry paths.  Seconds; no network.
# The stub `systemctl restart` creates a new aux session: stage 2 with pmb data when the installed unit has --pm-backup
# (PMB_EMPTY=1: without pmb data), otherwise a stage 1 session.
# Run from recorder_v4/production:  bash test_install_pmb_2.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd); PKG=$HERE/../package
# install_pmb_2.sh is pinned to the stage 2 package (its manifest 98d791be...); QMS #149 changed the package, so
# this harness can only pass at 4b79231.
if [ "$(sha256sum $PKG/SHA256SUMS | cut -c1-64)" != 98d791be66e8e0ba32b9beab4e1b8a4bc2b9c7b4d0905dd2c7cc7e01a8879bca ]; then
  echo "SKIP: the package is no longer the stage 2 package (check out 4b79231 to rerun this harness)"; exit 0
fi
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }

setup() {
  SB=$(mktemp -d); export SB PKG
  mkdir -p $SB/bin $SB/home/rv4_7b_incoming/package/reference_v3 $SB/home/rv4_7b_incoming/production \
    $SB/home/.config/gdrive $SB/home/rv4_quality $SB/home/rv4prod_records $SB/usr $SB/etc \
    $SB/srv/raw/second/session_OLD
  (cd $PKG && for f in $(awk '{print $2}' SHA256SUMS | tr -d '*') SHA256SUMS; do cp "$f" "$SB/home/rv4_7b_incoming/package/$f"; done)
  for f in recorder_v4_aux.service rv4prod_watch.py sync_rv4raw.sh pmb_ref.py pmb_ref_hourly.sh; do
    cp $HERE/$f $SB/home/rv4_7b_incoming/production/$f
  done
  sed -i "s#/home/ubuntu#$SB/home#g" $SB/home/rv4_7b_incoming/production/recorder_v4_aux.service
  echo "OLD WATCH" > $SB/usr/rv4prod_watch.py
  echo "OLD SYNC" > $SB/home/.config/gdrive/sync_rv4raw.sh; chmod 755 $SB/home/.config/gdrive/sync_rv4raw.sh
  echo "OLD UNIT stage 1" > $SB/etc/recorder_v4_aux.service
  printf '7 * * * * timing\n9 * * * * continuity\n' > $SB/crontab
  touch -d '1 hour ago' $SB/srv/raw/second/session_OLD
  cat > $SB/bin/sudo <<'EOF'
#!/bin/bash
args=(); skip=0
for a in "$@"; do
  if [ $skip = 1 ]; then skip=0; continue; fi
  case "$a" in -o|-g) skip=1; continue;; esac
  args+=("$a")
done
if [ -n "${BACKUP_FAIL:-}" ] && [ "${args[0]}" = cp ] && [ "${args[2]}" = "$BACKUP_FAIL" ]; then
  echo "PART" > "${args[3]}"; exit 1
fi
exec "${args[@]}"
EOF
  cat > $SB/bin/systemctl <<'EOF'
#!/bin/bash
case "$1" in
  show) if [[ "$*" == *InvocationID* ]]; then echo inv-1
        else printf 'ActiveState=active\nSubState=running\nNRestarts=0\nExecMainStartTimestamp=x\n'; fi;;
  is-active) echo active;;
  restart)
    echo "$*" >> "$SB/systemctl.log"
    n=$(( $(ls -d $SB/srv/raw/second/session_* | wc -l) + 1 )); d=$SB/srv/raw/second/session_N$n; mkdir -p $d
    if grep -q -- "--pm-backup" $SB/etc/recorder_v4_aux.service; then
      python - "$PKG/SHA256SUMS" "$d" 2 <<'PY'
import json, sys
pins = {l.split()[1].lstrip("*"): l.split()[0] for l in open(sys.argv[1])}
json.dump({"sources_sha256": {n: pins[n] for n in ("recorder_v4_proposed.py", "raw_capture.py")},
           "aux": {"source_sha256": pins["rv4_aux.py"], "stage": int(sys.argv[3]),
                   "components": {"binance_trades": True, "pm_backup": True, "pm": False}}},
          open(sys.argv[2] + "/session_manifest.json", "w"))
PY
      [ -n "${PMB_EMPTY:-}" ] || echo "pmb data" > $d/pmb_N_2026101517_001.jsonl.part
      echo "stage 2" > $SB/aux_running_on
    else
      echo '{"aux": {"stage": 1}}' > $d/session_manifest.json
      echo "stage 1" > $SB/aux_running_on
    fi;;
  *) echo "$*" >> "$SB/systemctl.log";;
esac
EOF
  cat > $SB/bin/crontab <<'EOF'
#!/bin/bash
if [ "$1" = -l ]; then
  n=$(( $(cat "$SB/crontab_l_count" 2>/dev/null || echo 0) + 1 )); echo $n > "$SB/crontab_l_count"
  [ -z "${CRONTAB_L_FAIL_FROM:-}" ] || [ $n -lt $CRONTAB_L_FAIL_FROM ] || exit 1
  cat "$SB/crontab"
elif [ "$1" = - ]; then cat > "$SB/crontab.new" && mv "$SB/crontab.new" "$SB/crontab"
else cp "$1" "$SB/crontab"; fi
EOF
  printf '#!/bin/bash\nexit 0\n' > $SB/bin/systemd-analyze
  printf '#!/bin/bash\n[ -z "${SLOW_SLEEP:-}" ] || exec /usr/bin/sleep 4\nexit 0\n' > $SB/bin/sleep
  printf '#!/bin/bash\necho Avail; echo 20000000000\n' > $SB/bin/df
  printf '#!/bin/bash\nexec python "$@"\n' > $SB/bin/python3
  chmod +x $SB/bin/*
  sed -e "s#/home/ubuntu#$SB/home#g" -e "s#/usr/local/lib/rv4prod#$SB/usr#g" -e "s#/etc/systemd/system#$SB/etc#g" \
      -e "s#/srv/rv4prod/raw#$SB/srv/raw#g" -e "s#mkdir -p -m 700#mkdir -p#" -e "s#mkdir -m 755#mkdir#" \
      $HERE/install_pmb_2.sh > $SB/install.sh                    # (NTFS under Git Bash cannot take mkdir -m)
}
inst() { PATH=$SB/bin:$PATH bash $SB/install.sh > $SB/out.txt 2>&1; echo $?; }
L() { echo $SB/home/rv4prod_records/install_pmb_2; }
crontab_is_original() { [ "$(cat $SB/crontab)" = "$(printf '7 * * * * timing\n9 * * * * continuity')" ]; }

echo "A: the stage 2 aux session has no backup data -> every change undone, aux back on the stage 1 unit"
setup
rc=$(PMB_EMPTY=1 inst)
check "exit 1" '[ "$rc" = 1 ]'
check "unit restored" '[ "$(cat $SB/etc/recorder_v4_aux.service)" = "OLD UNIT stage 1" ]'
check "aux restarted on the stage 1 unit" '[ "$(cat $SB/aux_running_on)" = "stage 1" ] && [ "$(grep -c restart $SB/systemctl.log)" = 2 ]'
check "watchdog and sync restored" '[ "$(cat $SB/usr/rv4prod_watch.py)" = "OLD WATCH" ] && [ "$(cat $SB/home/.config/gdrive/sync_rv4raw.sh)" = "OLD SYNC" ]'
check "new tools moved into the records" '[ ! -e $SB/usr/pmb_ref.py ] && [ -e $(L)/pmbref.added_by_run ] && [ -e $(L)/pmbhourly.added_by_run ]'
check "crontab unchanged" 'crontab_is_original'
check "restored.ok" '[ -e $(L)/restored.ok ]'

echo "B: a rerun after A completes"
rc=$(inst)
check "exit 0" '[ "$rc" = 0 ] && [ -e $(L)/done ] && ls -d $(L).failed_* > /dev/null 2>&1'
check "stage 2 unit, aux on stage 2" 'grep -q -- "--pm-backup" $SB/etc/recorder_v4_aux.service && [ "$(cat $SB/aux_running_on)" = "stage 2" ]'
check "tools installed" 'cmp -s $SB/usr/pmb_ref.py $HERE/pmb_ref.py && cmp -s $SB/usr/rv4prod_watch.py $HERE/rv4prod_watch.py'
check "cron line once, others kept" '[ "$(grep -c pmb_ref_hourly $SB/crontab)" = 1 ] && grep -qx "9 \* \* \* \* continuity" $SB/crontab'
check "rv4_7b verifies" '(cd $SB/home/rv4_7b && sha256sum -c --quiet SHA256SUMS)'
rm -rf $SB

echo "C: the sync backup fails after a partial copy -> only the watchdog undone, aux untouched"
setup
rc=$(BACKUP_FAIL=$SB/home/.config/gdrive/sync_rv4raw.sh inst)
check "exit 1" '[ "$rc" = 1 ]'
check "watchdog restored, sync untouched" '[ "$(cat $SB/usr/rv4prod_watch.py)" = "OLD WATCH" ] && [ "$(cat $SB/home/.config/gdrive/sync_rv4raw.sh)" = "OLD SYNC" ]'
check "aux never restarted" '! grep -q restart $SB/systemctl.log 2>/dev/null'
check "restored.ok" '[ -e $(L)/restored.ok ] && [ "$(cat $(L)/mutated)" = watch ]'
rm -rf $SB

echo "F: every crontab read after the backup fails -> all undone, aux back on stage 1"
setup
rc=$(CRONTAB_L_FAIL_FROM=3 inst)
check "exit 1" '[ "$rc" = 1 ]'
check "crontab restored" 'crontab_is_original'
check "unit restored, aux on stage 1" '[ "$(cat $SB/etc/recorder_v4_aux.service)" = "OLD UNIT stage 1" ] && [ "$(cat $SB/aux_running_on)" = "stage 1" ]'
check "restored.ok" '[ -e $(L)/restored.ok ]'
rm -rf $SB

echo "G: a TERM signal after the unit swap -> every change undone, aux back on stage 1"
setup
SLOW_SLEEP=1 PATH=$SB/bin:$PATH bash $SB/install.sh > $SB/out.txt 2>&1 &
pid=$!
for i in $(seq 1 40); do [ -e $SB/aux_running_on ] && break; /usr/bin/sleep 0.25; done
kill -TERM $pid
wait $pid; echo $? > $SB/rc
check "interrupted run exits 1" '[ "$(cat $SB/rc)" = 1 ] && grep -q "interrupted by a signal" $(L)/stopped.txt'
check "unit restored, aux on stage 1" '[ "$(cat $SB/etc/recorder_v4_aux.service)" = "OLD UNIT stage 1" ] && [ "$(cat $SB/aux_running_on)" = "stage 1" ]'
check "watchdog restored, restored.ok" '[ "$(cat $SB/usr/rv4prod_watch.py)" = "OLD WATCH" ] && [ -e $(L)/restored.ok ]'
rm -rf $SB

echo "E: an unknown leftover record directory = STOP, nothing changed"
setup
mkdir -p $(L)
rc=$(inst)
check "exit 1, nothing changed" '[ "$rc" = 1 ] && [ "$(cat $SB/usr/rv4prod_watch.py)" = "OLD WATCH" ] && [ ! -e $SB/systemctl.log ]'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
