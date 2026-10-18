#!/bin/bash
# Offline harness for install_ops_b1.sh (QMS #148): success (the watch replaced, four files, the baseline, three crontab
# lines); the import check fails (everything undone); the crontab readback fails (everything undone, the baseline moved
# aside); not the reviewed file; a prerequisite missing; a baseline already present; a crontab that already has a line;
# a lock that cannot be obtained (nothing changes).  The changes and any rollback run in the locked phase (#148 R3).
# Stubs: sudo, flock, install, crontab, python3.  Run from recorder_v4/production (an LF export):
#   bash test_install_ops_b1.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
QFILES="service_check.py rv4_summary.py worker_report.py eligibility_run.sh"
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
setup() {
  SB=$(mktemp -d); export SB
  mkdir -p $SB/bin $SB/home/rv4_ops_b1_incoming $SB/home/rv4_quality/health $SB/lib $SB/varlib \
    $SB/home/rv4prod_records/install_aux_watch $SB/home/rv4prod_records/install_labels_p2
  for f in aux_mem_watch.py $QFILES; do cp $HERE/$f $SB/home/rv4_ops_b1_incoming/; done
  echo "OLD WATCH" > $SB/lib/aux_mem_watch.py; echo "OLD RUN" > $SB/home/rv4_quality/eligibility_run.sh
  cp $HERE/rv4_research.py $SB/home/rv4_quality/                       # installed by labels part 2
  date > $SB/home/rv4prod_records/install_aux_watch/done; date > $SB/home/rv4prod_records/install_labels_p2/done
  printf '%s\n' "*/10 * * * * $SB/home/rv4_quality/eligibility_run.sh" > $SB/crontab.txt; cp $SB/crontab.txt $SB/crontab.orig
  printf '#!/bin/bash\n[ "$1" = -n ] && shift\n[ "$1" = -u ] && shift 2\nexec "$@"\n' > $SB/bin/sudo
  printf '#!/bin/bash\n[ "$1" = -w ] && shift 2\ncase "$1" in [0-9]*) exit 0;; esac\nshift\n[ $# -gt 0 ] && exec "$@"\nexit 0\n' > $SB/bin/flock
  printf '#!/bin/bash\na=(); while [ $# -gt 0 ]; do case $1 in -o|-g) shift 2;; *) a+=("$1"); shift;; esac; done\nexec /usr/bin/install "${a[@]}"\n' > $SB/bin/install
  printf '#!/bin/bash\nif [ "$1" = -l ]; then cat $SB/crontab.txt; else cp "$1" $SB/crontab.txt; fi\n' > $SB/bin/crontab
  printf '#!/bin/bash\ncase "$*" in *"service_check.py --baseline") echo "{}" > $SB/home/rv4_quality/health/service_baseline.json; echo "baseline: 23 running services, 81 enabled unit files"; exit 0;; esac\nexec python "$@"\n' > $SB/bin/python3
  chmod +x $SB/bin/*
  sed -e "s#/home/ubuntu#$SB/home#g" -e "s#/usr/local/lib/rv4prod#$SB/lib#g" -e "s#/var/lib/rv4_auxwatch#$SB/varlib#g" \
    -e "s#mkdir -p -m 700#mkdir -p#" $HERE/install_ops_b1.sh > $SB/install.sh
}
inst() { PATH=$SB/bin:$PATH bash $SB/install.sh > $SB/out.txt 2>&1; echo $?; }
L() { echo $SB/home/rv4prod_records/install_ops_b1; }
old() { [ "$(cat $SB/lib/aux_mem_watch.py)" = "OLD WATCH" ] && [ "$(cat $SB/home/rv4_quality/eligibility_run.sh)" = "OLD RUN" ] \
  && [ ! -e $SB/home/rv4_quality/service_check.py ] && [ ! -e $SB/home/rv4_quality/rv4_summary.py ] \
  && [ ! -e $SB/home/rv4_quality/worker_report.py ] && [ ! -e $SB/home/rv4_quality/health/service_baseline.json ] \
  && cmp -s $SB/crontab.txt $SB/crontab.orig; }

echo "A: success"
setup; rc=$(inst)
check "exit 0, done" '[ "$rc" = 0 ] && [ -e $(L)/done ]'
check "the watch and the four files installed" 'cmp -s $SB/lib/aux_mem_watch.py $HERE/aux_mem_watch.py && for f in $QFILES; do cmp -s $SB/home/rv4_quality/$f $HERE/$f || exit 1; done'
check "the baseline written" '[ -e $SB/home/rv4_quality/health/service_baseline.json ] && grep -q "23 running" $SB/out.txt'
check "three crontab lines added, the rest kept" '[ "$(diff $SB/crontab.orig $SB/crontab.txt | grep -c "^>")" = 3 ] && grep -qF "@reboot sleep 300" $SB/crontab.txt && grep -qF "30 23 * * *" $SB/crontab.txt && grep -qF "*/10 * * * * $SB/home/rv4_quality/eligibility_run.sh" $SB/crontab.txt'
rm -rf $SB

echo "B: the import check fails -> everything undone"
setup
printf '#!/bin/bash\ncase "$*" in *"import service_check"*) exit 1;; esac\nexec python "$@"\n' > $SB/bin/python3
rc=$(inst)
check "exit 1, restored.ok, everything as before" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && old'
rm -rf $SB

echo "C: the crontab readback fails -> everything undone, the baseline moved aside"
setup
printf '#!/bin/bash\nif [ "$1" = -l ]; then cat $SB/crontab.txt; else cp "$1" $SB/crontab.txt; [ -e $SB/once ] && exit 0; touch $SB/once; sed -i "/worker_report/d" $SB/crontab.txt; fi\n' > $SB/bin/crontab
rc=$(inst)
check "exit 1, restored.ok, everything as before" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && old && [ -e $(L)/baseline.added_by_run ]'
rm -rf $SB

echo "D: not the reviewed file -> STOP before any change"
setup; echo "# x" >> $SB/home/rv4_ops_b1_incoming/worker_report.py; rc=$(inst)
check "exit 1, nothing changed" '[ "$rc" = 1 ] && old && grep -q "not the reviewed file" $SB/out.txt && [ ! -e $(L)/mutated ]'
rm -rf $SB

echo "E: a prerequisite missing -> STOP"
setup; rm $SB/home/rv4prod_records/install_aux_watch/done; rc=$(inst)
check "exit 1, nothing changed" '[ "$rc" = 1 ] && old && [ ! -e $(L)/mutated ]'
rm -rf $SB

echo "F: a baseline already present -> STOP"
setup; echo "{}" > $SB/home/rv4_quality/health/service_baseline.json; rc=$(inst)
check "exit 1, nothing changed, the baseline kept" '[ "$rc" = 1 ] && [ ! -e $(L)/mutated ] && [ "$(cat $SB/home/rv4_quality/health/service_baseline.json)" = "{}" ]'
rm -rf $SB

echo "G: the crontab already has a service_check line -> STOP"
setup; echo "5 * * * * x service_check.py" >> $SB/crontab.txt; cp $SB/crontab.txt $SB/crontab.orig; rc=$(inst)
check "exit 1, nothing changed" '[ "$rc" = 1 ] && old && [ ! -e $(L)/mutated ]'
rm -rf $SB

echo "H: a lock cannot be obtained -> STOP, nothing changed"
setup; printf '#!/bin/bash\nexit 1\n' > $SB/bin/flock; rc=$(inst)
check "exit 1, nothing changed, a rerun allowed" '[ "$rc" = 1 ] && old && [ ! -e $(L)/mutated ] && [ -e $(L)/restored.ok ] && grep -q "locks were not obtained" $SB/out.txt'
rm -rf $SB

echo "I: the changes run inside both locks"
setup
printf '#!/bin/bash\n[ "$1" = -w ] && shift 2\necho "$1" >> $SB/locks\nshift\n[ $# -gt 0 ] && exec "$@"\nexit 0\n' > $SB/bin/flock
rc=$(inst)
check "the aux lock then the label lock, then done" '[ "$rc" = 0 ] && [ "$(sed -n 1p $SB/locks)" = "$SB/varlib/.lock" ] && [ "$(sed -n 2p $SB/locks)" = "$SB/home/rv4_quality/.eligibility.lock" ]'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
