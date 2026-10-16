#!/bin/bash
# Offline harness for install_restore.sh (QMS #127r1, #128): success, a failure of the last check after every change (all
# undone), an unknown leftover, and a pre-existing ENABLE_DELETION flag, with stub sudo/flock/python3.  Run from
# recorder_v4/production:  bash test_install_restore.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
FILES="sync_rv4raw.sh rv4_seal.py restore_test.py pmb_stage3.py pmb_ref.py restore_test.sh pm_chain_coverage.py pm_chain_hourly.sh pmb_stage3.sh"
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
setup() {
  SB=$(mktemp -d); export SB
  mkdir -p $SB/bin $SB/home/rv4_restore_incoming $SB/home/rv4_quality $SB/home/rv4prod_records $SB/home/.config/gdrive \
    $SB/usr $SB/srv/raw/second $SB/var
  for f in $FILES; do cp $HERE/$f $SB/home/rv4_restore_incoming/; done
  cp $HERE/pm_chain_check.py $SB/home/rv4_quality/
  echo "OLD SYNC" > $SB/home/.config/gdrive/sync_rv4raw.sh; chmod 755 $SB/home/.config/gdrive/sync_rv4raw.sh
  echo "OLD CHAIN" > $SB/home/rv4_quality/pm_chain_hourly.sh
  echo "OLD STAGE3SH" > $SB/home/rv4_quality/pmb_stage3.sh
  echo "OLD PMBREF" > $SB/usr/pmb_ref.py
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
  printf '#!/bin/bash\nexit 0\n' > $SB/bin/flock
  printf '#!/bin/bash\nif [ -n "${PY_FAIL_ON:-}" ] && [[ "$*" == *"$PY_FAIL_ON"* ]]; then exit 1; fi\nexec python "$@"\n' > $SB/bin/python3
  chmod +x $SB/bin/*
  sed -e "s#/home/ubuntu#$SB/home#g" -e "s#/usr/local/lib/rv4prod#$SB/usr#g" -e "s#/srv/rv4prod/raw#$SB/srv/raw#g" \
      -e "s#/var/lib/rv4_seal#$SB/var/seal#g" \
      -e "s#mkdir -p -m 700#mkdir -p#" $HERE/install_restore.sh > $SB/install.sh
}
inst() { PATH=$SB/bin:$PATH bash $SB/install.sh > $SB/out.txt 2>&1; echo $?; }
L() { echo $SB/home/rv4prod_records/install_restore; }
old() { [ "$(cat $SB/home/.config/gdrive/sync_rv4raw.sh)" = "OLD SYNC" ] && [ "$(cat $SB/usr/pmb_ref.py)" = "OLD PMBREF" ] \
  && [ "$(cat $SB/home/rv4_quality/pm_chain_hourly.sh)" = "OLD CHAIN" ] \
  && [ "$(cat $SB/home/rv4_quality/pmb_stage3.sh)" = "OLD STAGE3SH" ] && [ ! -e $SB/var/seal ]; }

echo "A: success"
setup
rc=$(inst)
check "exit 0, done" '[ "$rc" = 0 ] && [ -e $(L)/done ]'
check "files installed" 'cmp -s $SB/home/.config/gdrive/sync_rv4raw.sh $HERE/sync_rv4raw.sh && cmp -s $SB/usr/restore_test.py $HERE/restore_test.py && cmp -s $SB/usr/pmb_ref.py $HERE/pmb_ref.py && [ -x $SB/home/rv4_quality/restore_test.sh ] && cmp -s $SB/home/rv4_quality/pm_chain_coverage.py $HERE/pm_chain_coverage.py'
check "seal directory created, stage 3 wrapper installed" '[ -d $SB/var/seal ] && cmp -s $SB/home/rv4_quality/pmb_stage3.sh $HERE/pmb_stage3.sh'
check "seal trial ran into a temporary directory" 'grep -q "\"status\": \"empty\"" $(L)/seal_trial.txt && [ -z "$(ls $SB/var/seal)" ]'
rm -rf $SB

echo "B: the last check fails after every change -> all undone"
setup
rc=$(PY_FAIL_ON="--day" inst)
check "exit 1, restored.ok" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ]'
check "replaced files restored, new files and the seal directory moved aside" 'old && [ ! -e $SB/usr/restore_test.py ] && [ -e $(L)/restore_test.py.added_by_run ] && [ ! -e $SB/home/rv4_quality/pm_chain_coverage.py ] && [ -d $(L)/sealdir.added_by_run ]'
rm -rf $SB

echo "C: an unknown leftover, or an enable flag -> STOP, nothing changed"
setup
mkdir -p $(L)
rc=$(inst)
check "leftover: exit 1, nothing changed" '[ "$rc" = 1 ] && old'
rm -rf $SB
setup
mkdir -p $SB/home/rv4_quality/pmb_stage3 && touch $SB/home/rv4_quality/pmb_stage3/ENABLE_DELETION
rc=$(inst)
check "flag: exit 1, nothing changed" '[ "$rc" = 1 ] && old'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
