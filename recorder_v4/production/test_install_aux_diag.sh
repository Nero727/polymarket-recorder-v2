#!/bin/bash
# Offline harness for install_aux_diag.sh (QMS #149), on a fake package (its old manifest and the pins are set by sed):
# success (three files replaced, the manifest verified, a restart into a capturing new session); the restart does not
# resume (the files restored and the unit restarted again); not the reviewed file; not the expected package copy;
# the aux unit not active; the lock not obtained.  Stubs: sudo, flock, systemctl (restart makes a new session), sleep
# (the open chunks of the newest session grow).  Run from recorder_v4/production:  bash test_install_aux_diag.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
FILES="recorder_v4_proposed.py test_recorder_v4.py SHA256SUMS"
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
setup() {
  SB=$(mktemp -d); export SB
  P=$SB/home/rv4_7b; I=$SB/home/rv4_auxdiag_incoming; R=$SB/raw2
  mkdir -p $SB/bin $P $I $SB/home/rv4prod_records $R/session_1000_old $SB/varlib
  echo "x = 'old module'" > $P/recorder_v4_proposed.py; echo "old test" > $P/test_recorder_v4.py; echo "aux" > $P/rv4_aux.py
  (cd $P && sha256sum recorder_v4_proposed.py test_recorder_v4.py rv4_aux.py | sed 's/  / */' > SHA256SUMS)
  echo "x = 'new module'" > $I/recorder_v4_proposed.py; echo "new test" > $I/test_recorder_v4.py
  cp $P/rv4_aux.py $SB/rv4_aux.py
  (cd $I && cp $SB/rv4_aux.py . && sha256sum recorder_v4_proposed.py test_recorder_v4.py rv4_aux.py | sed 's/  / */' > SHA256SUMS \
    && rm rv4_aux.py)
  touch $R/session_1000_old/pmb_x.jsonl.part $R/session_1000_old/spot_x.jsonl.part
  echo active > $SB/state; echo 0 > $SB/restarts
  printf '#!/bin/bash\n[ "$1" = -n ] && shift\n[ "$1" = -u ] && shift 2\nexec "$@"\n' > $SB/bin/sudo
  printf '#!/bin/bash\n[ "$1" = -w ] && shift 2\nshift\n[ $# -gt 0 ] && exec "$@"\nexit 0\n' > $SB/bin/flock
  printf '#!/bin/bash\ncase "$1" in is-active) cat $SB/state;; restart) n=$(( $(cat $SB/restarts) + 1 )); echo $n > $SB/restarts; [ -e $SB/no_resume_$n ] && exit 0; d=$SB/raw2/session_$((1000 + n))_new; mkdir -p $d; touch $d/pmb_x.jsonl.part $d/spot_x.jsonl.part;; esac\nexit 0\n' > $SB/bin/systemctl
  printf '#!/bin/bash\nd=$(ls -d $SB/raw2/session_* | sort | tail -1); for f in $d/*.part; do echo xxxx >> $f; done\nexit 0\n' > $SB/bin/sleep
  printf '#!/bin/bash\nexec python "$@"\n' > $SB/bin/python3
  chmod +x $SB/bin/*
  pins="recorder_v4_proposed.py) echo $(sha256sum $I/recorder_v4_proposed.py | cut -c1-64);; test_recorder_v4.py) echo $(sha256sum $I/test_recorder_v4.py | cut -c1-64);; SHA256SUMS) echo $(sha256sum $I/SHA256SUMS | cut -c1-64);;"
  sed -e "s#/home/ubuntu#$SB/home#g" -e "s#/srv/rv4prod/raw/second#$R#g" -e "s#/var/lib/rv4_auxwatch#$SB/varlib#g" \
      -e "s#mkdir -p -m 700#mkdir -p#" -e "s#^OLD_MAN=.*#OLD_MAN=$(sha256sum $P/SHA256SUMS | cut -c1-64)#" \
      -e "/^  recorder_v4_proposed.py) echo/d" -e "/^  test_recorder_v4.py) echo/d" \
      -e "s#^  SHA256SUMS) echo [0-9a-f]*;;#  $pins#" $HERE/install_aux_diag.sh > $SB/install.sh
}
inst() { PATH=$SB/bin:$PATH bash $SB/install.sh > $SB/out.txt 2>&1; echo $?; }
L() { echo $SB/home/rv4prod_records/install_aux_diag; }
old() { [ "$(cat $P/recorder_v4_proposed.py)" = "x = 'old module'" ] && [ "$(cat $P/test_recorder_v4.py)" = "old test" ] \
  && (cd $P && sha256sum -c --quiet SHA256SUMS); }
new() { [ "$(cat $P/recorder_v4_proposed.py)" = "x = 'new module'" ] && [ "$(cat $P/test_recorder_v4.py)" = "new test" ] \
  && (cd $P && sha256sum -c --quiet SHA256SUMS); }

echo "A: success"
setup; rc=$(inst)
check "exit 0, done, the new files and a verified manifest" '[ "$rc" = 0 ] && [ -e $(L)/done ] && new'
check "one restart into a new session" '[ "$(cat $SB/restarts)" = 1 ] && grep -q session_1001_new $(L)/new_session'
rm -rf $SB

echo "B: the restart does not resume -> the old package back, restarted again"
setup; touch $SB/no_resume_1; rc=$(inst)
check "exit 1, restored.ok, the old files, two restarts" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && old && [ "$(cat $SB/restarts)" = 2 ] && grep -q "restored and restarted" $(L)/restart_after_restore'
rm -rf $SB

echo "C: not the reviewed file -> STOP before any change"
setup; echo "x" >> $I/recorder_v4_proposed.py; rc=$(inst)
check "exit 1, nothing changed, no restart" '[ "$rc" = 1 ] && old && [ "$(cat $SB/restarts)" = 0 ] && [ ! -e $(L)/mutated ]'
rm -rf $SB

echo "D: not the expected package copy -> STOP"
setup; echo "changed" > $P/rv4_aux.py; rc=$(inst)
check "exit 1, no restart" '[ "$rc" = 1 ] && [ "$(cat $SB/restarts)" = 0 ] && [ ! -e $(L)/mutated ]'
rm -rf $SB

echo "E: the aux unit not active -> STOP"
setup; echo inactive > $SB/state; rc=$(inst)
check "exit 1, nothing changed, no restart" '[ "$rc" = 1 ] && old && [ "$(cat $SB/restarts)" = 0 ]'
rm -rf $SB

echo "F: the lock is not obtained -> STOP"
setup; printf '#!/bin/bash\nexit 1\n' > $SB/bin/flock; rc=$(inst)
check "exit 1, nothing changed, no restart" '[ "$rc" = 1 ] && old && [ "$(cat $SB/restarts)" = 0 ] && grep -q "not obtained" $SB/out.txt'
rm -rf $SB

echo "G: the aux unit stops during the lock wait -> STOP inside the lock, nothing changed (#149 R1)"
setup; printf '#!/bin/bash\n[ "$1" = -w ] && shift 2\nshift\necho inactive > $SB/state\n[ $# -gt 0 ] && exec "$@"\nexit 0\n' > $SB/bin/flock
rc=$(inst)
check "exit 1, nothing changed, no restart" '[ "$rc" = 1 ] && old && [ "$(cat $SB/restarts)" = 0 ] && [ ! -e $(L)/mutated ] && grep -q "inside the lock" $(L)/stopped.txt'
rm -rf $SB

echo "H: the unit dies right after its chunks grew -> no success (#149 R2)"
setup
printf '#!/bin/bash\ncase "$1" in is-active) n=$(( $(cat $SB/active_calls 2>/dev/null || echo 0) + 1 )); echo $n > $SB/active_calls; [ $n -le 3 ] && echo active || echo inactive;; restart) n=$(( $(cat $SB/restarts) + 1 )); echo $n > $SB/restarts; d=$SB/raw2/session_$((1000 + n))_new; mkdir -p $d; touch $d/pmb_x.jsonl.part $d/spot_x.jsonl.part;; esac\nexit 0\n' > $SB/bin/systemctl
rc=$(inst)
check "exit 1, not done, the restore restart reported as not resumed" '[ "$rc" = 1 ] && [ ! -e $(L)/done ] && grep -q "did NOT resume" $(L)/restart_after_restore'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
