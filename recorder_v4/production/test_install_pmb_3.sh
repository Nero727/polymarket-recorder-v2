#!/bin/bash
# Offline harness for install_pmb_3.sh (QMS #124): success, a crontab readback failure after every change (all
# undone), an unknown leftover, and a pre-existing ENABLE_DELETION flag, with stub sudo/crontab.  Run from
# recorder_v4/production:  bash test_install_pmb_3.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
# install_pmb_3.sh is pinned to the files it installed; later rounds changed some of them, so it can only pass at
# d5dd981.
stale=$(for p in sync_rv4raw.sh:2c1cdf7a4a3cbf46675bd45c1a20d2446a07778860149819c71c10ffcfbbae31 pmb_stage3.py:935d35761450de13c0d08fd2334a8c83b5263989707f9791a5fc8d40bb4e2f3d pmb_stage3.sh:399b140a975748a9225dc53bab041d11ee15b6cafc7ce705c0d9884077f9b4b1; do
  [ "$(sha256sum $HERE/${p%%:*} | cut -c1-64)" = "${p#*:}" ] || echo -n "${p%%:*} "; done)
if [ -n "$stale" ]; then
  echo "SKIP: install_pmb_3.sh pins files changed since it ran: $stale(check out d5dd981 to rerun this harness)"; exit 0
fi
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
setup() {
  SB=$(mktemp -d); export SB
  mkdir -p $SB/bin $SB/home/rv4_pmb3_incoming $SB/home/rv4_quality $SB/home/rv4prod_records $SB/home/.config/gdrive \
    $SB/usr $SB/srv/raw/second
  cp $HERE/sync_rv4raw.sh $HERE/pmb_stage3.py $HERE/pmb_stage3.sh $SB/home/rv4_pmb3_incoming/
  cp $HERE/pmb_ref.py $SB/usr/pmb_ref.py
  echo "OLD SYNC" > $SB/home/.config/gdrive/sync_rv4raw.sh; chmod 755 $SB/home/.config/gdrive/sync_rv4raw.sh
  printf '35 0 * * * sync\n25 * * * * pmb\n' > $SB/crontab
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
  printf '#!/bin/bash\nexec python "$@"\n' > $SB/bin/python3
  chmod +x $SB/bin/*
  sed -e "s#/home/ubuntu#$SB/home#g" -e "s#/usr/local/lib/rv4prod#$SB/usr#g" -e "s#/srv/rv4prod/raw#$SB/srv/raw#g" \
      -e "s#mkdir -p -m 700#mkdir -p#" $HERE/install_pmb_3.sh > $SB/install.sh
}
inst() { PATH=$SB/bin:$PATH bash $SB/install.sh > $SB/out.txt 2>&1; echo $?; }
L() { echo $SB/home/rv4prod_records/install_pmb_3; }
original() { [ "$(cat $SB/crontab)" = "$(printf '35 0 * * * sync\n25 * * * * pmb')" ]; }

echo "A: success"
setup
rc=$(inst)
check "exit 0, done" '[ "$rc" = 0 ] && [ -e $(L)/done ]'
check "files installed" 'cmp -s $SB/home/.config/gdrive/sync_rv4raw.sh $HERE/sync_rv4raw.sh && cmp -s $SB/usr/pmb_stage3.py $HERE/pmb_stage3.py && [ -x $SB/home/rv4_quality/pmb_stage3.sh ]'
check "one cron line, others kept" '[ "$(grep -c pmb_stage3.sh $SB/crontab)" = 1 ] && grep -qx "25 \* \* \* \* pmb" $SB/crontab'
check "deletion not enabled" '[ ! -e $SB/home/rv4_quality/pmb_stage3/ENABLE_DELETION ]'
rm -rf $SB

echo "B: crontab readback fails after every change -> all undone"
setup
rc=$(CRONTAB_L_FAIL_FROM=3 inst)
check "exit 1, restored.ok" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ]'
check "sync restored, new files moved aside" '[ "$(cat $SB/home/.config/gdrive/sync_rv4raw.sh)" = "OLD SYNC" ] && [ ! -e $SB/usr/pmb_stage3.py ] && [ -e $(L)/stage3py.added_by_run ]'
check "crontab restored" 'original'
rm -rf $SB

echo "C: an unknown leftover, or an enable flag before installation -> STOP, nothing changed"
setup
mkdir -p $(L)
rc=$(inst)
check "leftover: exit 1, sync untouched" '[ "$rc" = 1 ] && [ "$(cat $SB/home/.config/gdrive/sync_rv4raw.sh)" = "OLD SYNC" ]'
rm -rf $SB
setup
mkdir -p $SB/home/rv4_quality/pmb_stage3 && touch $SB/home/rv4_quality/pmb_stage3/ENABLE_DELETION
rc=$(inst)
check "flag: exit 1, nothing changed" '[ "$rc" = 1 ] && [ "$(cat $SB/home/.config/gdrive/sync_rv4raw.sh)" = "OLD SYNC" ] && original'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
