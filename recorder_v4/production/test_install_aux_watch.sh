#!/bin/bash
# Offline harness for install_aux_watch.sh (QMS #144 R1): success (file, state, cron); the baseline run fails (all
# undone); the cron install fails (all undone); not the reviewed file; a previous watch present; an unknown leftover.
# Stubs: sudo (drops -n), install (drops -o/-g), python3 (the baseline run is stubbed), systemctl.  Run from
# recorder_v4/production (an LF export):  bash test_install_aux_watch.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
# install_aux_watch.sh is pinned to the files it installed; later rounds changed some of them, so it can only pass at
# e156266.
stale=$(for p in aux_mem_watch.py:a043fb0a8c79cf5c845220075a6c3962b397beba8fc3f5f558de3297c33ca40f; do
  [ "$(sha256sum $HERE/${p%%:*} | cut -c1-64)" = "${p#*:}" ] || echo -n "${p%%:*} "; done)
if [ -n "$stale" ]; then
  echo "SKIP: install_aux_watch.sh pins files changed since it ran: $stale(check out e156266 to rerun this harness)"; exit 0
fi
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
setup() {
  SB=$(mktemp -d); export SB
  mkdir -p $SB/bin $SB/home/rv4_auxwatch_incoming $SB/lib $SB/cron.d $SB/varlib $SB/home/rv4prod_records
  cp $HERE/aux_mem_watch.py $HERE/install_aux_watch.sh $SB/home/rv4_auxwatch_incoming/
  printf '#!/bin/bash\n[ "$1" = -n ] && shift\nexec "$@"\n' > $SB/bin/sudo
  printf '#!/bin/bash\na=(); while [ $# -gt 0 ]; do case $1 in -o|-g) shift 2;; *) a+=("$1"); shift;; esac; done\nexec /usr/bin/install "${a[@]}"\n' > $SB/bin/install
  printf '#!/bin/bash\nif [ "$1" = -I ] && [ $# = 2 ] && [[ "$2" == */aux_mem_watch.py ]]; then [ -e $SB/baseline_fails ] && { echo "aux_mem_watch: ERROR x"; exit 1; }; mkdir -p $SB/varlib/rv4_auxwatch; echo "{}" > $SB/varlib/rv4_auxwatch/state.json; echo "2026-10-18T15:00:00Z aux active anon=45 MiB"; exit 0; fi\nexec python "$@"\n' > $SB/bin/python3
  printf '#!/bin/bash\nexit 0\n' > $SB/bin/systemctl
  chmod +x $SB/bin/*
  sed -e "s#/home/ubuntu#$SB/home#g" -e "s#/usr/local/lib/rv4prod#$SB/lib#g" -e "s#/etc/cron.d#$SB/cron.d#g" \
    -e "s#/var/lib/rv4_auxwatch#$SB/varlib/rv4_auxwatch#g" -e "s#mkdir -p -m 700#mkdir -p#" \
    $HERE/install_aux_watch.sh > $SB/install.sh
}
inst() { PATH=$SB/bin:$PATH bash $SB/install.sh > $SB/out.txt 2>&1; echo $?; }
L() { echo $SB/home/rv4prod_records/install_aux_watch; }
clean() { [ ! -e $SB/lib/aux_mem_watch.py ] && [ ! -e $SB/cron.d/rv4-aux-mem-watch ] && [ ! -e $SB/varlib/rv4_auxwatch ]; }

echo "A: success"
setup; rc=$(inst)
check "exit 0, done" '[ "$rc" = 0 ] && [ -e $(L)/done ]'
check "file, state and cron installed" 'cmp -s $SB/lib/aux_mem_watch.py $HERE/aux_mem_watch.py && [ -e $SB/varlib/rv4_auxwatch/state.json ] && grep -qF "2-59/5 * * * * root /usr/bin/python3 -I $SB/lib/aux_mem_watch.py" $SB/cron.d/rv4-aux-mem-watch'
check "the baseline line is reported" 'grep -q "baseline: 2026-10-18T15:00:00Z aux active" $SB/out.txt'
rm -rf $SB

echo "B: the baseline run fails -> all undone"
setup; touch $SB/baseline_fails; rc=$(inst)
check "exit 1, restored.ok, nothing left" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && clean'
rm -rf $SB

echo "C: the cron install fails -> all undone"
setup
printf '#!/bin/bash\ncase "${@: -1}" in *rv4-aux-mem-watch) exit 1;; esac\na=(); while [ $# -gt 0 ]; do case $1 in -o|-g) shift 2;; *) a+=("$1"); shift;; esac; done\nexec /usr/bin/install "${a[@]}"\n' > $SB/bin/install
rc=$(inst)
check "exit 1, restored.ok, nothing left (state moved into the records)" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && clean && [ -e $(L)/state.added_by_run/state.json ]'
rm -rf $SB

echo "D: not the reviewed file -> STOP before any change"
setup; echo "# x" >> $SB/home/rv4_auxwatch_incoming/aux_mem_watch.py; rc=$(inst)
check "exit 1, nothing changed" '[ "$rc" = 1 ] && clean && grep -q "not the reviewed file" $SB/out.txt && [ ! -e $(L)/mutated ]'
rm -rf $SB

echo "E: a previous watch present -> STOP"
setup; echo "* * * * * root x" > $SB/cron.d/rv4-aux-mem-watch; rc=$(inst)
check "exit 1, the old cron file kept, nothing installed" '[ "$rc" = 1 ] && [ "$(cat $SB/cron.d/rv4-aux-mem-watch)" = "* * * * * root x" ] && [ ! -e $SB/lib/aux_mem_watch.py ]'
rm -rf $SB

echo "F: an unknown leftover -> STOP"
setup; mkdir -p $(L); rc=$(inst)
check "exit 1, nothing changed" '[ "$rc" = 1 ] && clean'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
