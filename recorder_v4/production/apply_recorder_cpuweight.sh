#!/bin/bash
# The recorders' CPU weight (QMS #163; DESIGN_QUALITY_OPS.md A21): CPUWeight=1000 for recorder_v4.service and
# recorder_v4_aux.service, live, without a restart (systemctl set-property: the cgroup's cpu.weight now, and a
# persistent drop-in /etc/systemd/system.control/<unit>.d/50-CPUWeight.conf).  Every background job (cron.service,
# the rv4-*/run-* stage scopes, rv4-wslag) is a sibling of the recorders in system.slice at weight 100.
#   - Before: each unit active; its MainPID, ActiveEnterTimestamp and drop-in paths recorded; no control drop-in yet.
#   - After: each cgroup's cpu.weight is 1000; MainPID and ActiveEnterTimestamp are unchanged (no restart); the drop-in
#     lists CPUWeight=1000.
#   - Any failure after the first change: both units are set back to CPUWeight=100 and checked; STOP.
# Rollback by hand: sudo systemctl set-property <unit> CPUWeight=100 (never "systemctl revert": it removes drop-ins).
# UNITS and RECORDS may be set to test it on a scratch unit.  Run as ubuntu: bash apply_recorder_cpuweight.sh
set -u -o pipefail
UNITS=${UNITS:-"recorder_v4.service recorder_v4_aux.service"}
R=${RECORDS:-/home/ubuntu/rv4prod_records/apply_recorder_cpuweight}
W=1000
stop() { echo "STOP: $*" >&2; echo "$*" >> $R/stopped.txt; exit 1; }
[ -e $R ] && { echo "STOP: $R exists (an earlier run): look at it first" >&2; exit 1; }
mkdir -m 700 $R || { echo "STOP: cannot create $R" >&2; exit 1; }
ident() { systemctl show "$1" -p MainPID -p ActiveEnterTimestamp; }
weight() { local cg; cg=$(systemctl show "$1" -p ControlGroup --value) && [ -n "$cg" ] && cat /sys/fs/cgroup$cg/cpu.weight; }
for u in $UNITS; do
  [ "$(systemctl is-active $u)" = active ] || stop "$u is not active; nothing changed"
  ident $u > $R/$u.ident || stop "cannot read $u; nothing changed"
  systemctl show $u -p DropInPaths -p CPUWeight > $R/$u.before
  systemctl show $u -p DropInPaths --value | tr ' ' '\n' | grep -q "/system.control/" \
    && stop "$u already has a control drop-in; nothing changed"
done
rollback() {
  local u ok=1
  for u in $UNITS; do sudo -n systemctl set-property $u CPUWeight=100 && [ "$(weight $u)" = 100 ] || ok=0; done
  [ $ok = 1 ] && echo "rolled back: CPUWeight=100, checked" >> $R/stopped.txt || echo "ROLLBACK INCOMPLETE" >> $R/stopped.txt
}
for u in $UNITS; do
  sudo -n systemctl set-property $u CPUWeight=$W || { rollback; stop "set-property $u failed; rolled back"; }
done
for u in $UNITS; do
  [ "$(weight $u)" = $W ] || { rollback; stop "$u: cpu.weight is not $W; rolled back"; }
  [ "$(ident $u)" = "$(cat $R/$u.ident)" ] || { rollback; stop "$u restarted or changed identity; rolled back"; }
  d=$(systemctl show $u -p DropInPaths --value | tr ' ' '\n' | grep "/system.control/.*CPUWeight" | head -1)
  [ -n "$d" ] && grep -qx "CPUWeight=$W" "$d" || { rollback; stop "$u: no drop-in with CPUWeight=$W; rolled back"; }
  { echo "$u"; ident $u; echo "cpu.weight $(weight $u)"; echo "drop-in $d"; } >> $R/after.txt
done
date -u +%FT%TZ > $R/done
echo "CPUWeight=$W set on: $UNITS (no restart); records in $R"
