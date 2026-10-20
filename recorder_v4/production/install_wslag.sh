#!/bin/bash
# The 1013 diagnostic sampler (QMS #157; DESIGN_QUALITY_OPS.md A17): installs ws_lag_sampler.py (root,
# /usr/local/lib/rv4prod), the unit rv4-wslag.service (read-only file system except /var/lib/rv4_wslag, Nice 10,
# CPUQuota 5 %, MemoryMax 50M, bounded restarts, no dependency on the recorders) and its state directory, and starts it.
# New files only; no recorder, recorder unit, cron or package change.  Files pinned by sha256.
#   - checks first (nothing changes): pins, syntax, that none of the files exists, both recorders active, free disk;
#   - apply, each change recorded first: the library file, the state directory, the unit file, daemon-reload, enable
#     --now; then the check: within 40 s the day file has a header and >= 10 samples, the newest without read errors
#     and with both recorders' socket lists, and the unit is active;
#   - any failure undoes the recorded changes (the unit disabled and stopped first; the state directory with its samples
#     moved into this run's records); restored.ok only after the undo is verified.  A recorded change without a
#     verified restore is undone again by the parent (the corrected pattern of QMS #154 R1).
# The workstation first copies the files into /home/ubuntu/rv4_wslag_incoming/.
# Run as: bash /home/ubuntu/rv4_wslag_incoming/install_wslag.sh
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_wslag_incoming; LIB=/usr/local/lib/rv4prod; L=/home/ubuntu/rv4prod_records/install_wslag
SD=/var/lib/rv4_wslag; UNITF=/etc/systemd/system/rv4-wslag.service; U=rv4-wslag.service
pin() { case $1 in
  ws_lag_sampler.py) echo 770a8a1f0a892d403d65b97c41ae400f17e5b4ffe4de77723e065002a17d1492;;
  rv4-wslag.service) echo a535baf01cb0de727f9f50e3ff5e4ffdd4e505d34831e5a8e9983062aa34d4d6;;
  esac; }

stopped() {                     # disable --now must succeed; then, within 30 s: inactive or failed (transitional states
  local k st en                 # waited out, query errors fail closed), not enabled, and no sampler process left
  sudo -n systemctl disable --now $U > $L/disable.out 2>&1 || { echo "disable --now failed" >> $L/stopped.txt; return 1; }
  for k in $(seq 1 15); do
    st=$(systemctl is-active $U 2>/dev/null); en=$(systemctl is-enabled $U 2>/dev/null)
    pgrep -f "$LIB/ws_lag_sampler.py" > /dev/null; pr=$?         # #157r2 R3: 1 = no match, 0 = a process, else error
    if [ $pr -gt 1 ]; then echo "pgrep failed (exit $pr)" >> $L/stopped.txt; return 1; fi
    if { [ "$st" = inactive ] || [ "$st" = failed ]; } && [ "$en" = disabled ] && [ $pr = 1 ]; then
      return 0
    fi
    sleep 2
  done
  echo "the sampler was not verified stopped and disabled (state '$st', enabled '$en')" >> $L/stopped.txt
  return 1
}
restore() {
  local ok=1 n
  if [ -e $L/mutated ]; then
    for n in $(tac $L/mutated); do
      case $n in
        enable) stopped || { ok=0; break; };;                    # #157r1 R3: nothing is moved or removed before
        reload) ;;
        unit) sudo -n rm -f $UNITF && sudo -n systemctl daemon-reload || ok=0;;
        statedir) [ ! -e $SD ] || sudo -n mv $SD $L/wslag.added_by_run || ok=0;;
        lib) sudo -n rm -f $LIB/ws_lag_sampler.py || ok=0;;
        *) ok=0;;
      esac
    done
  fi
  [ $ok = 1 ] && [ ! -e $UNITF ] && [ ! -e $LIB/ws_lag_sampler.py ] && [ ! -e $SD ] && date -u +%FT%TZ > $L/restored.ok
}
die() {
  echo "STOP: $*" >&2; echo "$*" >> $L/stopped.txt
  restore || true
  [ -e $L/restored.ok ] && echo "the recorded changes were undone; a rerun may follow" >&2 || echo "RESTORE INCOMPLETE: see $L" >&2
  exit 1
}
if [ "${1:-}" = --recover ]; then restore && exit 0; exit 1; fi
if [ "${1:-}" = --apply ]; then
  trap 'die "interrupted by a signal"' INT TERM HUP
  trap '[ -e $L/done ] || [ -e $L/stopped.txt ] || die "unexpected exit"' EXIT
  echo lib >> $L/mutated || die "record of the library file"
  sudo -n install -m 644 -o root -g root $I/ws_lag_sampler.py $LIB/.ws_lag_sampler.py.new \
    && sudo -n mv -f $LIB/.ws_lag_sampler.py.new $LIB/ws_lag_sampler.py && sudo -n cmp -s $I/ws_lag_sampler.py $LIB/ws_lag_sampler.py \
    || die "installing ws_lag_sampler.py"
  echo statedir >> $L/mutated || die "record of the state directory"
  sudo -n install -d -m 755 -o root -g root $SD || die "creating the state directory"
  echo unit >> $L/mutated || die "record of the unit file"
  sudo -n install -m 644 -o root -g root $I/rv4-wslag.service $UNITF && sudo -n cmp -s $I/rv4-wslag.service $UNITF \
    || die "installing the unit file"
  echo reload >> $L/mutated || die "record of the reload"
  sudo -n systemctl daemon-reload || die "daemon-reload"
  echo enable >> $L/mutated || die "record of the enable"
  sudo -n systemctl enable --now $U > $L/enable.out 2>&1 || die "enable --now: $(tail -1 $L/enable.out)"
  ok=0
  for k in $(seq 1 20); do
    sleep 2
    if python3 -I - $SD > $L/check.out 2>&1 <<'EOF'
import json, sys
from pathlib import Path
f = sorted(Path(sys.argv[1]).glob("wslag_*.jsonl"))[-1]
recs = [json.loads(x) for x in f.read_text().splitlines()]
s = [r for r in recs if r.get("k") == "s"]
assert recs[0].get("k") == "h" and len(s) >= 10, f"{len(s)} samples"
last = s[-1]
assert last["err"] == [], last["err"]
assert all(last["u"][u] and last["u"][u]["socks"] is not None for u in ("recorder_v4", "recorder_v4_aux")), "sockets"
print(len(s), "samples;", {u: len(last["u"][u]["socks"]) for u in last["u"]}, "sockets")
EOF
    then ok=1; break; fi
  done
  [ $ok = 1 ] || die "the sampler did not produce valid samples within 40 s: $(tail -1 $L/check.out)"
  [ "$(systemctl is-active $U)" = active ] || die "the unit is not active"
  date -u +%FT%TZ > $L/done
  exit 0
fi

ts=$(date -u +%Y%m%dT%H%M%SZ)
if [ -e $L ]; then
  [ -e $L/restored.ok ] && [ ! -e $L/done ] || { echo "STOP: $L exists and is not a restored failed run" >&2; exit 1; }
  mv $L $L.failed_$ts || { echo "STOP: cannot move the failed run's records aside" >&2; exit 1; }
fi
mkdir -p -m 700 $L || exit 1
stop() { echo "STOP: $*" >&2; echo "$*" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok; exit 1; }   # nothing changed
for f in ws_lag_sampler.py rv4-wslag.service; do
  [ "$(sha256sum $I/$f | cut -c1-64)" = "$(pin $f)" ] || stop "$f is not the reviewed file"
done
python3 -I -c "import ast, sys; ast.parse(open(sys.argv[1]).read())" $I/ws_lag_sampler.py || stop "syntax of ws_lag_sampler.py"
[ ! -e $LIB/ws_lag_sampler.py ] && [ ! -e $UNITF ] && [ ! -e $SD ] || stop "a file of this install exists already"
for u in recorder_v4 recorder_v4_aux; do
  [ "$(systemctl is-active $u.service)" = active ] || stop "$u is not active (the check needs both)"
done
[ "$(df --output=avail -B1 / | tail -1)" -ge $((9 * 1024 * 1024 * 1024)) ] || stop "less than 9 GB free on /"
SELF=$(readlink -f "$0")
bash "$SELF" --apply
rc=$?
[ -e $L/done ] && { echo "rv4-wslag installed and sampling: $(tail -1 $L/check.out); records in $L"; exit 0; }
if [ -e $L/mutated ] && [ ! -e $L/restored.ok ]; then   # a change without a verified restore (#154 R1 pattern)
  echo "the apply phase ended after a change without a verified restore (exit $rc)" >> $L/stopped.txt
  bash "$SELF" --recover
  [ -e $L/restored.ok ] || echo "RESTORE INCOMPLETE: see $L" >&2
  exit 1
fi
[ -e $L/stopped.txt ] && exit 1
echo "STOP: the apply phase did not run or changed nothing (exit $rc); nothing changed" >&2
echo "apply phase without a change (exit $rc)" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok
exit 1
