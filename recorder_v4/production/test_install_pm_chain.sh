#!/bin/bash
# Offline harness for install_pm_chain.sh (QMS #123): success, a crontab readback failure after the change, and the
# run-once guard, against a sandbox with a stub crontab.  Run from recorder_v4/production: bash test_install_pm_chain.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
# install_pm_chain.sh is pinned to the files it installed; later rounds changed some of them, so it can only pass at
# 2456d42.
stale=$(for p in pm_chain_check.py:4bfb8afba564cd4f34a3d280f9ef25c806912916c9f685aea793b1d381b65632 pm_chain_hourly.sh:42bdea730187fa65ea3984db4fe85b8ef32bca567bb83e61a33170a6692c07d6; do
  [ "$(sha256sum $HERE/${p%%:*} | cut -c1-64)" = "${p#*:}" ] || echo -n "${p%%:*} "; done)
if [ -n "$stale" ]; then
  echo "SKIP: install_pm_chain.sh pins files changed since it ran: $stale(check out 2456d42 to rerun this harness)"; exit 0
fi
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
setup() {
  SB=$(mktemp -d); export SB
  mkdir -p $SB/bin $SB/home/rv4_pmchain_incoming $SB/home/rv4_quality $SB/home/rv4prod_records
  cp $HERE/pm_chain_check.py $HERE/pm_chain_hourly.sh $SB/home/rv4_pmchain_incoming/
  printf '7 * * * * timing\n25 * * * * pmb\n' > $SB/crontab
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
  sed -e "s#/home/ubuntu#$SB/home#g" -e "s#mkdir -p -m 700#mkdir -p#" $HERE/install_pm_chain.sh > $SB/install.sh
}
inst() { PATH=$SB/bin:$PATH bash $SB/install.sh > $SB/out.txt 2>&1; echo $?; }
L() { echo $SB/home/rv4prod_records/install_pm_chain; }
original() { [ "$(cat $SB/crontab)" = "$(printf '7 * * * * timing\n25 * * * * pmb')" ]; }

echo "A: success"
setup
rc=$(inst)
check "exit 0, done" '[ "$rc" = 0 ] && [ -e $(L)/done ]'
check "files installed" 'cmp -s $SB/home/rv4_quality/pm_chain_check.py $HERE/pm_chain_check.py && [ -x $SB/home/rv4_quality/pm_chain_hourly.sh ]'
check "one cron line, others kept" '[ "$(grep -c pm_chain_hourly $SB/crontab)" = 1 ] && grep -qx "25 \* \* \* \* pmb" $SB/crontab'
rc=$(inst)
check "run once" '[ "$rc" = 1 ] && grep -q "run once" $SB/out.txt'
rm -rf $SB

echo "B: the crontab readback fails after the change -> files moved aside, crontab restored"
setup
rc=$(CRONTAB_L_FAIL_FROM=3 inst)
check "exit 1" '[ "$rc" = 1 ]'
check "crontab restored" 'original'
check "files moved into the records" '[ ! -e $SB/home/rv4_quality/pm_chain_check.py ] && [ -e $(L)/pm_chain_check.py.added_by_run ]'
rm -rf $SB

echo "C: a file that is not the reviewed one -> STOP, nothing changed"
setup
echo "# changed" >> $SB/home/rv4_pmchain_incoming/pm_chain_check.py
rc=$(inst)
check "exit 1, nothing installed, crontab untouched" '[ "$rc" = 1 ] && [ ! -e $SB/home/rv4_quality/pm_chain_check.py ] && original'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
