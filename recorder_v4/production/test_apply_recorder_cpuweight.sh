#!/bin/bash
# Harness for apply_recorder_cpuweight.sh (QMS #163, #163 R1-R2), on the box: it needs root through sudo.  Two
# persistent scratch units (rv4-cwtest1/2: /bin/sleep) are created fresh for every case and removed with their control
# drop-ins at the end.  A sudo stub on PATH can make a set-property to 1000 set 900 instead (a failed post-check), fail
# every set-property to 100 (a failed rollback), or pause after the first change (for a TERM).
# Cases:
#   A  success;
#   B  a live weight other than 100 before the run: stop, nothing changed;
#   C  a failed post-check: rolled back and verified, exit 1;
#   D  the rollback fails too: ROLLBACK INCOMPLETE on stderr and in the record, exit 2;
#   E  TERM after the first change: rolled back and verified, exit 1;
#   F  a rerun with the same records directory refuses;
#   G  an inactive unit: nothing changed.
# Run on the box:  bash test_apply_recorder_cpuweight.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
U="rv4-cwtest1.service rv4-cwtest2.service"
T=$(mktemp -d); export T
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
units_down() {
  sudo -n systemctl stop rv4-cwtest1 rv4-cwtest2 2>/dev/null
  sudo -n rm -rf /etc/systemd/system.control/rv4-cwtest1.service.d /etc/systemd/system.control/rv4-cwtest2.service.d
}
fresh() {      # fresh scratch units at weight 100 with no control drop-in; no injection flags
  units_down
  for n in 1 2; do
    printf "[Unit]\nDescription=rv4 cpuweight scratch test $n\n[Service]\nExecStart=/bin/sleep 900\n" \
      | sudo -n tee /etc/systemd/system/rv4-cwtest$n.service > /dev/null
  done
  sudo -n systemctl daemon-reload; sudo -n systemctl start rv4-cwtest1 rv4-cwtest2; sleep 0.5
  rm -f $T/flag_* $T/at_first; rm -rf $T/rec
}
w() { cat /sys/fs/cgroup/system.slice/$1.service/cpu.weight; }
s() { systemctl show $1.service -p CPUWeight --value; }
mkdir -p $T/bin
cat > $T/bin/sudo <<'EOF'
#!/bin/bash
[ "$1" = -n ] && shift
if [ "$1" = systemctl ] && [ "$2" = set-property ]; then
  u=$3; v=$4
  [ -e $T/flag_wrong ] && [ "$v" = CPUWeight=1000 ] && v=CPUWeight=900
  [ -e $T/flag_rbfail ] && [ "$v" = CPUWeight=100 ] && exit 1
  /usr/bin/sudo -n systemctl set-property $u $v; rc=$?
  if [ -e $T/flag_slow ] && [ "$4" = CPUWeight=1000 ] && [ ! -e $T/at_first ]; then touch $T/at_first; sleep 5; fi
  exit $rc
fi
exec /usr/bin/sudo -n "$@"
EOF
chmod +x $T/bin/sudo
run() { PATH=$T/bin:$PATH UNITS="${UNITS:-$U}" RECORDS=$T/rec bash $HERE/apply_recorder_cpuweight.sh > $T/out 2> $T/err; echo $?; }

echo "A: success"
fresh; rc=$(run); p1=$(cat $T/rec/rv4-cwtest1.service.ident)
check "exit 0, both at 1000 (live and set), the drop-ins, no restart" '[ "$rc" = 0 ] && [ "$(w rv4-cwtest1)" = 1000 ] && [ "$(w rv4-cwtest2)" = 1000 ] && [ "$(s rv4-cwtest1)" = 1000 ] && [ -e $T/rec/done ] && [ "$(systemctl show rv4-cwtest1 -p MainPID -p ActiveEnterTimestamp)" = "$p1" ] && grep -qx CPUWeight=1000 /etc/systemd/system.control/rv4-cwtest2.service.d/50-CPUWeight.conf'

echo "F: a rerun with the same records refuses"
rc=$(run)
check "exit 1, nothing changed" '[ "$rc" = 1 ] && grep -q "exists (an earlier run)" $T/err && [ "$(w rv4-cwtest1)" = 1000 ]'

echo "B: a live weight other than 100 before the run -> stop, nothing changed"
fresh; echo 200 | sudo -n tee /sys/fs/cgroup/system.slice/rv4-cwtest2.service/cpu.weight > /dev/null; rc=$(run)
check "exit 1, the reason, weights unchanged (100, 200), no drop-in" '[ "$rc" = 1 ] && grep -q "live cpu.weight is 200, not 100; nothing changed" $T/err && [ "$(w rv4-cwtest1)" = 100 ] && [ "$(w rv4-cwtest2)" = 200 ] && [ ! -e /etc/systemd/system.control/rv4-cwtest1.service.d ]'

echo "C: a failed post-check -> rolled back and verified, exit 1"
fresh; touch $T/flag_wrong; rc=$(run)
check "exit 1, 'rolled back' after verification, both at 100 live and set" '[ "$rc" = 1 ] && grep -q "cpu.weight is not 1000" $T/err && grep -q "^rolled back: CPUWeight=100, live and set, checked" $T/rec/stopped.txt && [ "$(w rv4-cwtest1)" = 100 ] && [ "$(w rv4-cwtest2)" = 100 ] && [ "$(s rv4-cwtest1)" = 100 ] && [ "$(s rv4-cwtest2)" = 100 ]'

echo "D: the rollback fails too -> ROLLBACK INCOMPLETE on stderr and in the record, exit 2, never 'rolled back'"
fresh; touch $T/flag_wrong $T/flag_rbfail; rc=$(run)
check "exit 2, ROLLBACK INCOMPLETE naming both units, no 'rolled back'" '[ "$rc" = 2 ] && grep -q "ROLLBACK INCOMPLETE for: rv4-cwtest1.service rv4-cwtest2.service" $T/err && grep -q "ROLLBACK INCOMPLETE" $T/rec/stopped.txt && ! grep -q "^rolled back" $T/rec/stopped.txt && [ "$(w rv4-cwtest1)" = 900 ]'

echo "E: TERM after the first change -> rolled back and verified, exit 1"
fresh; touch $T/flag_slow
( PATH=$T/bin:$PATH UNITS="$U" RECORDS=$T/rec bash $HERE/apply_recorder_cpuweight.sh > $T/out 2> $T/err; echo $? > $T/rc ) &
while [ ! -e $T/at_first ]; do sleep 0.1; done
kill -TERM $(pgrep -f "bash $HERE/apply_recorder_cpuweight.sh" | head -1); wait
check "exit 1, interrupted, rolled back, both at 100 live and set" '[ "$(cat $T/rc)" = 1 ] && grep -q "interrupted by a signal" $T/err && grep -q "^rolled back" $T/rec/stopped.txt && [ "$(w rv4-cwtest1)" = 100 ] && [ "$(w rv4-cwtest2)" = 100 ] && [ "$(s rv4-cwtest1)" = 100 ]'

echo "G: an inactive unit -> nothing changed"
fresh; rc=$(UNITS="rv4-cwtest-none.service" run)
check "exit 1, nothing changed" '[ "$rc" = 1 ] && grep -q "is not active; nothing changed" $T/err'

units_down
for n in 1 2; do sudo -n rm -f /etc/systemd/system/rv4-cwtest$n.service; done
sudo -n systemctl daemon-reload; rm -rf $T
[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
