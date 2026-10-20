#!/bin/bash
# The recorders' CPU weight (QMS #163, #163 R1-R2; DESIGN_QUALITY_OPS.md A21): CPUWeight=1000 for recorder_v4.service
# and recorder_v4_aux.service, live, without a restart (systemctl set-property: the cgroup's cpu.weight now, and a
# persistent drop-in /etc/systemd/system.control/<unit>.d/50-CPUWeight.conf).  Every background job (cron.service,
# the rv4-*/run-* stage scopes, rv4-wslag) is a sibling of the recorders in system.slice at weight 100.  A weight gives
# a relative share under contention, not strict priority, and reserves nothing.
#   - Before any change (R1): each unit is active; its MainPID, ActiveEnterTimestamp, CPUWeight setting and drop-in
#     paths are read successfully and recorded; its live cpu.weight reads exactly 100; it has no control drop-in yet.
#     Otherwise the script stops with nothing changed.
#   - After: each cgroup's cpu.weight is 1000; MainPID and ActiveEnterTimestamp are unchanged (no restart); the drop-in
#     holds CPUWeight=1000.
#   - A failed step after the first change, or INT/TERM/HUP from then on, rolls both units back to CPUWeight=100.
#     "rolled back" is reported only after each unit's live cpu.weight and its systemd setting read 100 (R2).
#     Otherwise ROLLBACK INCOMPLETE names the units, on stderr and in the record, with exit 2.
# Rollback by hand: sudo systemctl set-property <unit> CPUWeight=100 (never "systemctl revert": it removes drop-ins).
# UNITS and RECORDS may be set to test it on scratch units.  Run as ubuntu: bash apply_recorder_cpuweight.sh
set -u -o pipefail
UNITS=${UNITS:-"recorder_v4.service recorder_v4_aux.service"}
R=${RECORDS:-/home/ubuntu/rv4prod_records/apply_recorder_cpuweight}
W=1000
note() { echo "$*" >&2; echo "$*" >> $R/stopped.txt || echo "(the record could not be written)" >&2; }
stop() { note "STOP: $*"; exit 1; }
[ -e $R ] && { echo "STOP: $R exists (an earlier run): look at it first" >&2; exit 1; }
mkdir -m 700 $R || { echo "STOP: cannot create $R" >&2; exit 1; }
ident() { systemctl show "$1" -p MainPID -p ActiveEnterTimestamp; }
weight() { local cg; cg=$(systemctl show "$1" -p ControlGroup --value) && [ -n "$cg" ] && cat /sys/fs/cgroup$cg/cpu.weight; }
setting() { systemctl show "$1" -p CPUWeight --value; }
for u in $UNITS; do                                            # R1: nothing is changed unless every read succeeds
  [ "$(systemctl is-active $u)" = active ] || stop "$u is not active; nothing changed"
  ident $u > $R/$u.ident && [ -s $R/$u.ident ] || stop "cannot read $u's identity; nothing changed"
  s=$(setting $u) || stop "cannot read $u's CPUWeight setting; nothing changed"
  d=$(systemctl show $u -p DropInPaths --value) || stop "cannot read $u's drop-in paths; nothing changed"
  w=$(weight $u) || stop "cannot read $u's live cpu.weight; nothing changed"
  printf 'CPUWeight=%s\nDropInPaths=%s\ncpu.weight=%s\n' "$s" "$d" "$w" > $R/$u.before || stop "cannot record $u"
  [ "$w" = 100 ] || stop "$u's live cpu.weight is $w, not 100; nothing changed"
  echo "$d" | tr ' ' '\n' | grep -q "/system.control/" && stop "$u already has a control drop-in; nothing changed"
done
rollback() {   # 0 only when every unit's live weight and systemd setting read 100 afterwards (R2)
  local u bad=""
  for u in $UNITS; do
    sudo -n systemctl set-property $u CPUWeight=100
    [ "$(weight $u)" = 100 ] && [ "$(setting $u)" = 100 ] || bad="$bad $u"
  done
  if [ -z "$bad" ]; then note "rolled back: CPUWeight=100, live and set, checked for: $UNITS"; return 0; fi
  note "ROLLBACK INCOMPLETE for:$bad -- check by hand: systemctl show <unit> -p CPUWeight; cat /sys/fs/cgroup/system.slice/<unit>/cpu.weight"
  return 1
}
undo() {       # a failure after the first change: roll back, then exit 1 (rolled back) or 2 (ROLLBACK INCOMPLETE)
  trap '' INT TERM HUP
  note "STOP: $*"
  rollback && exit 1
  exit 2
}
trap 'undo "interrupted by a signal"' INT TERM HUP
for u in $UNITS; do
  sudo -n systemctl set-property $u CPUWeight=$W || undo "set-property $u failed"
done
for u in $UNITS; do
  [ "$(weight $u)" = $W ] || undo "$u: cpu.weight is not $W"
  [ "$(ident $u)" = "$(cat $R/$u.ident)" ] || undo "$u restarted or changed identity"
  d=$(systemctl show $u -p DropInPaths --value | tr ' ' '\n' | grep "/system.control/.*CPUWeight" | head -1)
  [ -n "$d" ] && grep -qx "CPUWeight=$W" "$d" || undo "$u: no drop-in with CPUWeight=$W"
  { echo "$u"; ident $u; echo "cpu.weight $(weight $u)"; echo "drop-in $d"; } >> $R/after.txt || undo "cannot record $u"
done
trap - INT TERM HUP
date -u +%FT%TZ > $R/done || echo "(the done marker could not be written; the change is in place and verified)" >&2
echo "CPUWeight=$W set on: $UNITS (no restart); records in $R"
