#!/bin/bash
# Offline harness for install_worker_p2.sh (QMS #146): success; a failing install step after the backup (restored);
# a file that is not the reviewed one; no worker installed; the new file does not import; an unknown leftover.
# Stubs: flock, python3.
# Run from recorder_v4/production (an LF export):  bash test_install_worker_p2.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
setup() {
  SB=$(mktemp -d); export SB
  mkdir -p $SB/bin $SB/home/rv4_worker_p2_incoming $SB/home/rv4_quality $SB/home/rv4prod_records/install_worker
  cp $HERE/segments_unit.py $SB/home/rv4_worker_p2_incoming/
  echo "UNIT v1" > $SB/home/rv4_quality/segments_unit.py; date > $SB/home/rv4prod_records/install_worker/done
  printf '#!/bin/bash\nexit 0\n' > $SB/bin/flock
  printf '#!/bin/bash\nexec python "$@"\n' > $SB/bin/python3; chmod +x $SB/bin/*
  sed -e "s#/home/ubuntu#$SB/home#g" -e "s#mkdir -p -m 700#mkdir -p#" $HERE/install_worker_p2.sh > $SB/install.sh
}
inst() { PATH=$SB/bin:$PATH bash $SB/install.sh > $SB/out.txt 2>&1; echo $?; }
L() { echo $SB/home/rv4prod_records/install_worker_p2; }
v1() { [ "$(cat $SB/home/rv4_quality/segments_unit.py)" = "UNIT v1" ]; }

echo "A: success"
setup; rc=$(inst)
check "exit 0, done, installed, backup kept" '[ "$rc" = 0 ] && [ -e $(L)/done ] && cmp -s $SB/home/rv4_quality/segments_unit.py $HERE/segments_unit.py && [ "$(cat $(L)/segments_unit.py.before)" = "UNIT v1" ]'
rm -rf $SB

echo "B: the install step fails after the backup -> restored"
setup; sed -i 's#^install -m 644 \$I/\$F \$Q/\$F && cmp -s \$I/\$F \$Q/\$F#cp /dev/null $Q/$F \&\& false#' $SB/install.sh; rc=$(inst)
check "exit 1, restored.ok, v1 back" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && v1'
rm -rf $SB

echo "C: not the reviewed file -> STOP before any change"
setup; echo "# changed" >> $SB/home/rv4_worker_p2_incoming/segments_unit.py; rc=$(inst)
check "exit 1, nothing changed" '[ "$rc" = 1 ] && v1 && grep -q "not the reviewed file" $SB/out.txt'
rm -rf $SB

echo "D: the worker is not installed -> STOP"
setup; rm $SB/home/rv4prod_records/install_worker/done; rc=$(inst)
check "exit 1, nothing changed" '[ "$rc" = 1 ] && v1'
rm -rf $SB

echo "F: the installed file does not import -> restored"
setup; printf '#!/bin/bash\ncase "$*" in *"import segments_unit"*) exit 1;; esac\nexec python "$@"\n' > $SB/bin/python3
rc=$(inst)
check "exit 1, restored.ok, v1 back" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && v1'
rm -rf $SB

echo "E: an unknown leftover -> STOP"
setup; mkdir -p $(L); rc=$(inst)
check "exit 1, nothing changed" '[ "$rc" = 1 ] && v1'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
