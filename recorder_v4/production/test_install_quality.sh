#!/bin/bash
# Offline harness for install_quality.sh (QMS #129): success, a crontab readback failure after every change (all undone,
# the root cron file too), an unknown leftover, and a segments.py that is not the approved tool, with stub
# sudo/crontab/flock/python3.  Run from recorder_v4/production (an LF export):  bash test_install_quality.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
FILES="coverage.py coverage_hourly.sh chain_recovered.py segments_unit.py segments_hourly.sh restore_monthly.sh pm_chain_check.py pm_chain_coverage.py pm_chain_hourly.sh restore_test.sh restore_test.py health_chrony.sh"
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
setup() {
  SB=$(mktemp -d); export SB
  mkdir -p $SB/bin $SB/home/rv4_quality_incoming $SB/home/rv4_quality $SB/home/rv4prod_records $SB/home/rv4_7b \
    $SB/usr $SB/etc/cron.d
  for f in $FILES; do cp $HERE/$f $SB/home/rv4_quality_incoming/; done
  for f in pmb_ref.py pmb_stage3.py rv4_seal.py; do cp $HERE/$f $SB/usr/; done
  echo "OLD RESTORE PY" > $SB/usr/restore_test.py
  echo "OLD CHAIN SH" > $SB/home/rv4_quality/pm_chain_hourly.sh
  cp $HERE/pm_chain_check.py $SB/home/rv4_quality/pm_chain_check.py
  git -C "${REPO:-$HERE/../..}" show quality-pipeline:recorder_v4/quality/segments.py > $SB/home/rv4_quality/segments.py
  touch $SB/home/rv4_7b/raw_replay.py
  printf '35 0 * * * sync\n40 * * * * chain\n' > $SB/crontab
  cat > $SB/bin/sudo <<'EOF'
#!/bin/bash
args=(); skip=0
for a in "$@"; do
  if [ $skip = 1 ]; then skip=0; continue; fi
  case "$a" in -o|-g|-u) skip=1; continue;; -n) continue;; esac
  args+=("$a")
done
exec "${args[@]}"
EOF
  cat > $SB/bin/crontab <<'EOF'
#!/bin/bash
if [ "$1" = -l ]; then
  n=$(( $(cat "$SB/crontab_l_count" 2>/dev/null || echo 0) + 1 )); echo $n > "$SB/crontab_l_count"
  [ -z "${CRONTAB_L_FAIL_FROM:-}" ] || [ $n -lt $CRONTAB_L_FAIL_FROM ] || exit 1
  cat "$SB/crontab"
else cp "$1" "$SB/crontab"; fi
EOF
  printf '#!/bin/bash\nexit 0\n' > $SB/bin/flock
  printf '#!/bin/bash\nexec python "$@"\n' > $SB/bin/python3
  chmod +x $SB/bin/*
  sed -e "s#/home/ubuntu#$SB/home#g" -e "s#/usr/local/lib/rv4prod#$SB/usr#g" -e "s#/etc/cron.d#$SB/etc/cron.d#g" \
      -e "s#mkdir -p -m 700#mkdir -p#" $HERE/install_quality.sh > $SB/install.sh
}
inst() { PATH=$SB/bin:$PATH bash $SB/install.sh > $SB/out.txt 2>&1; echo $?; }
L() { echo $SB/home/rv4prod_records/install_quality; }
original() { [ "$(cat $SB/crontab)" = "$(printf '35 0 * * * sync\n40 * * * * chain')" ] && [ ! -e $SB/etc/cron.d/rv4-health-chrony ] \
  && [ "$(cat $SB/usr/restore_test.py)" = "OLD RESTORE PY" ] && [ "$(cat $SB/home/rv4_quality/pm_chain_hourly.sh)" = "OLD CHAIN SH" ]; }

echo "A: success"
setup
rc=$(inst)
check "exit 0, done" '[ "$rc" = 0 ] && [ -e $(L)/done ]'
check "files installed" 'cmp -s $SB/home/rv4_quality/coverage.py $HERE/coverage.py && cmp -s $SB/usr/restore_test.py $HERE/restore_test.py && [ -x $SB/usr/health_chrony.sh ] && [ -x $SB/home/rv4_quality/segments_hourly.sh ]'
check "three cron lines, the others kept; root cron file" '[ "$(grep -c rv4_quality $SB/crontab)" = 3 ] && grep -qx "40 \* \* \* \* chain" $SB/crontab && grep -q health_chrony.sh $SB/etc/cron.d/rv4-health-chrony'
check "segments.py untouched" 'git -C "${REPO:-$HERE/../..}" show quality-pipeline:recorder_v4/quality/segments.py | cmp -s - $SB/home/rv4_quality/segments.py'
rm -rf $SB

echo "B: crontab readback fails after every change -> all undone"
setup
rc=$(CRONTAB_L_FAIL_FROM=3 inst)
check "exit 1, restored.ok" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ]'
check "everything as before, new files moved aside" 'original && [ ! -e $SB/home/rv4_quality/coverage.py ] && [ -e $(L)/coverage.py.added_by_run ] && [ -e $(L)/rootcron.added_by_run ]'
rm -rf $SB

echo "C: a leftover, or a segments.py that is not the approved tool -> STOP, nothing changed"
setup
mkdir -p $(L)
rc=$(inst)
check "leftover: exit 1, nothing changed" '[ "$rc" = 1 ] && original'
rm -rf $SB
setup
echo "# changed" >> $SB/home/rv4_quality/segments.py
rc=$(inst)
check "segments.py pin: exit 1, nothing changed" '[ "$rc" = 1 ] && original && grep -q "not the approved" $SB/out.txt'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
