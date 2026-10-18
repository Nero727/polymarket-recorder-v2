#!/bin/bash
# Offline harness for install_labels_p2.sh (QMS #143r1): success (three files, no crontab call); the import check fails
# after every change (all restored); the second install fails (the files changed so far restored, the third untouched);
# a file that is not the reviewed one; part 1 not installed; an unknown leftover; the label lock held.  Stubs: flock,
# python3, crontab (records calls), install (for case C).  Run from recorder_v4/production (an LF export):
#   bash test_install_labels_p2.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
# install_labels_p2.sh is pinned to the files it installed; later rounds changed some of them, so it can only pass at
# de934bd.
stale=$(for p in eligibility.py:d82790d6957b0fe1ddc7dfbd3972300be8b367bcf62faf7e30db0b74ce7b0b03 rv4_research.py:daf39a5362b4023e614078e2521c118d52775fded4c111f9d2b8b232d5d482cd eligibility_run.sh:f039fa320b2f5cd59848bc863635eb77c879b2fd90f387f5e250772ca1dea558; do
  [ "$(sha256sum $HERE/${p%%:*} | cut -c1-64)" = "${p#*:}" ] || echo -n "${p%%:*} "; done)
if [ -n "$stale" ]; then
  echo "SKIP: install_labels_p2.sh pins files changed since it ran: $stale(check out de934bd to rerun this harness)"; exit 0
fi
FILES="eligibility.py rv4_research.py eligibility_run.sh"
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
setup() {
  SB=$(mktemp -d); export SB
  mkdir -p $SB/bin $SB/home/rv4_labels_p2_incoming $SB/home/rv4_quality/pm_chain $SB/home/rv4prod_records/install_labels
  for f in $FILES; do cp $HERE/$f $SB/home/rv4_labels_p2_incoming/; echo "OLD $f" > $SB/home/rv4_quality/$f; done
  date > $SB/home/rv4prod_records/install_labels/done
  printf '#!/bin/bash\nexit 0\n' > $SB/bin/flock
  printf '#!/bin/bash\necho "$@" >> $SB/crontab.calls\n' > $SB/bin/crontab
  printf '#!/bin/bash\nexec python "$@"\n' > $SB/bin/python3
  chmod +x $SB/bin/*
  sed -e "s#/home/ubuntu#$SB/home#g" -e "s#mkdir -p -m 700#mkdir -p#" $HERE/install_labels_p2.sh > $SB/install.sh
}
inst() { PATH=$SB/bin:$PATH bash $SB/install.sh > $SB/out.txt 2>&1; echo $?; }
L() { echo $SB/home/rv4prod_records/install_labels_p2; }
old() { for f in $FILES; do [ "$(cat $SB/home/rv4_quality/$f)" = "OLD $f" ] || return 1; done; }

echo "A: success"
setup; rc=$(inst)
check "exit 0, done" '[ "$rc" = 0 ] && [ -e $(L)/done ]'
check "files installed, backups kept" 'for f in $FILES; do cmp -s $SB/home/rv4_quality/$f $HERE/$f && [ "$(cat $(L)/$f.before)" = "OLD $f" ] || exit 1; done'
check "the runner is executable, no crontab call" '[ -x $SB/home/rv4_quality/eligibility_run.sh ] && [ ! -e $SB/crontab.calls ]'
rm -rf $SB

echo "B: the import check fails after every change -> all restored"
setup
printf '#!/bin/bash\ncase "$*" in *"import eligibility, rv4_research"*) exit 1;; esac\nexec python "$@"\n' > $SB/bin/python3
rc=$(inst)
check "exit 1, restored.ok, everything as before" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && old'
rm -rf $SB

echo "C: the second install fails -> the changed files restored, the third untouched"
setup
printf '#!/bin/bash\ncase "${@: -1}" in *rv4_research.py) echo junk > "${@: -1}"; exit 1;; esac\nexec /usr/bin/install "$@"\n' > $SB/bin/install
chmod +x $SB/bin/install; rc=$(inst)
check "exit 1, restored.ok, everything as before" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && old'
check "two files were recorded" '[ "$(cat $(L)/mutated | tr "\n" " ")" = "eligibility.py rv4_research.py " ]'
rm -rf $SB

echo "D: not the reviewed file -> STOP before any change"
setup; echo "# x" >> $SB/home/rv4_labels_p2_incoming/rv4_research.py; rc=$(inst)
check "exit 1, nothing changed" '[ "$rc" = 1 ] && old && grep -q "not the reviewed file" $SB/out.txt && [ ! -e $(L)/mutated ]'
rm -rf $SB

echo "E: part 1 not installed -> STOP"
setup; rm $SB/home/rv4prod_records/install_labels/done; rc=$(inst)
check "exit 1, nothing changed" '[ "$rc" = 1 ] && old && grep -q "part 1" $SB/out.txt'
rm -rf $SB

echo "F: an unknown leftover -> STOP"
setup; mkdir -p $(L); rc=$(inst)
check "exit 1, nothing changed" '[ "$rc" = 1 ] && old'
rm -rf $SB

echo "G: the label lock is held -> STOP"
setup; printf '#!/bin/bash\nexit 1\n' > $SB/bin/flock; rc=$(inst)
check "exit 1, nothing changed" '[ "$rc" = 1 ] && old && grep -q "label lock" $SB/out.txt && [ ! -e $(L)/mutated ]'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
