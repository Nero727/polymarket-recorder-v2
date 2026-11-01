#!/bin/bash
# Offline harness for install_stop_evidence.sh (QMS #180r1 L, G) in a sandbox: paths and pins set by sed in the
# installer and in stop_evidence.py; the first run uses the box's real `systemctl show` and /proc (read-only).
# Cases: A success; B not the reviewed file; C already installed; D the first run fails -> nothing left; E --rollback
# keeps the records and the state.  Linux (the box): bash test_install_stop_evidence.sh, beside the two files and
# session_boot.py.
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
setup() {
  SB=$(mktemp -d); export SB
  mkdir -p $SB/home/rv4_se_incoming $SB/lib $SB/var $SB/cron.d $SB/home/rv4prod_records $SB/health $SB/sb
  cp $HERE/session_boot.py $SB/lib/
  sed -e "s#/var/lib/rv4_stopev#$SB/var/rv4_stopev#g" -e "s#/home/ubuntu/rv4prod_records#$SB/home/rv4prod_records#g" \
      -e "s#/home/ubuntu/rv4_quality/health#$SB/health#g" -e "s#/var/lib/rv4_sessionboot#$SB/sb#g" \
      $HERE/stop_evidence.py > $SB/home/rv4_se_incoming/stop_evidence.py
  NEW=$(sha256sum $SB/home/rv4_se_incoming/stop_evidence.py | cut -c1-64)
  SBP=$(sha256sum $SB/lib/session_boot.py | cut -c1-64)
  sed -e "s#/home/ubuntu#$SB/home#g" -e "s#/usr/local/lib/rv4prod#$SB/lib#g" -e "s#/etc/cron.d#$SB/cron.d#g" \
      -e "s#/var/lib/rv4_stopev#$SB/var/rv4_stopev#g" -e 's#\[ "$(id -u)" = 0 \]#true#' \
      -e "s#install -m 644 -o root -g root#install -m 644#g" -e "s#^NEW=.*#NEW=$NEW#" -e "s#^SB=.*#SB=$SBP#" \
      $HERE/install_stop_evidence.sh > $SB/install.sh
}
inst() { bash $SB/install.sh "$@" > $SB/out.txt 2>&1; echo $?; }
L() { echo $SB/home/rv4prod_records/install_stop_evidence; }

echo "A: success"
setup; rc=$(inst)
check "exit 0, done, the cron line, the tool at its pin, installed_at, a first lifecycle record" \
  '[ "$rc" = 0 ] && [ -e $(L)/done ] && grep -q "stop_evidence.py --cron" $SB/cron.d/rv4-stop-evidence && cmp -s $SB/lib/stop_evidence.py $SB/home/rv4_se_incoming/stop_evidence.py && [ -s $SB/var/rv4_stopev/installed_at ] && ls $SB/var/rv4_stopev/lifecycle_*.jsonl > /dev/null && ls $SB/health/lifecycle_*.jsonl > /dev/null'
rm -rf $SB

echo "B: not the reviewed file -> STOP, nothing installed"
setup; echo "# x" >> $SB/home/rv4_se_incoming/stop_evidence.py; rc=$(inst)
check "exit 1, no tool, no cron line, no state" '[ "$rc" = 1 ] && [ ! -e $SB/lib/stop_evidence.py ] && [ ! -e $SB/cron.d/rv4-stop-evidence ] && [ ! -e $SB/var/rv4_stopev ]'
rm -rf $SB

echo "C: already installed in part -> STOP"
setup; mkdir $SB/var/rv4_stopev; rc=$(inst)
check "exit 1, no cron line" '[ "$rc" = 1 ] && [ ! -e $SB/cron.d/rv4-stop-evidence ]'
rm -rf $SB

echo "D: the first run fails -> nothing left installed"
setup; sed -i 's#^def observe(#raise SystemExit(5)\ndef observe(#' $SB/home/rv4_se_incoming/stop_evidence.py
NEW=$(sha256sum $SB/home/rv4_se_incoming/stop_evidence.py | cut -c1-64); sed -i "s#^NEW=.*#NEW=$NEW#" $SB/install.sh
rc=$(inst)
check "exit 1, restored.ok, no tool, no cron line, the state moved aside" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && [ ! -e $SB/lib/stop_evidence.py ] && [ ! -e $SB/cron.d/rv4-stop-evidence ] && [ ! -e $SB/var/rv4_stopev ] && ls -d $SB/var/rv4_stopev.failed_* > /dev/null'
rm -rf $SB

echo "E: --rollback -> no cron line, no tool; records and state kept"
setup; rc=$(inst); mkdir -p $SB/home/rv4prod_records/stops/second/session_1_a; touch $SB/home/rv4prod_records/stops/second/session_1_a/gate.json
rc2=$(inst --rollback)
check "exit 0, no cron line, no tool, records kept, state renamed" '[ "$rc" = 0 ] && [ "$rc2" = 0 ] && [ ! -e $SB/cron.d/rv4-stop-evidence ] && [ ! -e $SB/lib/stop_evidence.py ] && [ -e $SB/home/rv4prod_records/stops/second/session_1_a/gate.json ] && ls -d $SB/var/rv4_stopev.rolled_back_* > /dev/null'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
