#!/bin/bash
# E3 (DESIGN_SOAK.md, QMS #180r1): the staggered restart of both recorders inside a declared slot (S4, or the closing
# restart).  Every stop goes through stop_evidence.py --restart (L, G, the persisted operation record); nothing here
# stops or starts a unit itself.
#   0. aux_mem_watch's lock (/var/lib/rv4_auxwatch/.lock, fd 5) is taken (up to 10 min) and held until exit, so the
#      watch cannot restart the aux meanwhile.
#   1. The aux is restarted in an eligible moment (minute 4-9 of a 15-minute window, outside 00:00-03:30, the disk
#      margin): exit 3 (a precheck failed, nothing stopped) waits and retries within the slot; any other non-zero
#      exit stops here and the main is not touched.  Exit 0 means its old session passed G and the new one captures.
#   2. Wait (up to AUX_COV_WAIT, 80 min) until the new aux session's first coverage hour is written and lists it ok.
#   3/4. The main is restarted in an eligible moment within the slot, its old session expected, with the aux rechecked
#      by the operation's prechecks immediately before the stop (the new aux observed in its live lifecycle and
#      capturing, its newest coverage hour ok).  Exit 3 waits and retries; anything else stops.
#   5. restart_<ts>/summary.json: the slot, both operation records and gate results, the sessions and the gaps.
# Exit 0 = both restarts done with G passed; 1 = stopped (see summary.json: which step, and whether the main was
# restarted); 2 = the slot ended before a restart could run (S4 missed if the label is S4).
# Run as root: bash restart_staggered.sh --slot-end EPOCH --label S4|closure
set -u -o pipefail
umask 022
SE=/usr/local/lib/rv4prod/stop_evidence.py; WL=/var/lib/rv4_auxwatch/.lock; COV=/home/ubuntu/rv4_quality/coverage
SBD=/var/lib/rv4_sessionboot; OUT=/home/ubuntu/rv4prod_records/soak
PRE="--window-min 4-9 --avoid 00:00-03:30 --min-free-bytes 8000000000"
AUX_COV_WAIT=${AUX_COV_WAIT:-4800}; POLL=${POLL:-30}; LOCK_WAIT=${LOCK_WAIT:-600}
[ "$(id -u)" = 0 ] || { echo "STOP: run as root" >&2; exit 1; }
SLOT_END=""; LABEL=""
while [ $# -gt 0 ]; do
  case $1 in --slot-end) SLOT_END=$2; shift 2;; --label) LABEL=$2; shift 2;; *) echo "STOP: bad argument $1" >&2; exit 1;;
  esac
done
[[ "$SLOT_END" =~ ^[0-9]+$ ]] && [[ "$LABEL" =~ ^(S4|closure)$ ]] || { echo "usage: --slot-end EPOCH --label S4|closure" >&2
                                                                   exit 1; }
D=$OUT/restart_$(date -u +%Y%m%dT%H%M%SZ)_$LABEL
mkdir -p -m 755 $D || exit 1
log() { echo "$(date -u +%FT%TZ) $*" | tee -a $D/log.txt; }
field() { python3 -I -c "import json, sys; print(json.load(open(sys.argv[1])).get(sys.argv[2]))" "$1" "$2"; }
now() { date -u +%s; }
in_slot() { [ "$(now)" -lt "$SLOT_END" ]; }
eligible() {                            # minute 4-9 of a window and outside 00:00-03:30 UTC
  local m h; m=$((10#$(date -u +%M))); h=$((10#$(date -u +%H)))
  [ $((m % 15)) -ge 4 ] && [ $((m % 15)) -le 9 ] && [ $((h * 60 + m)) -ge 210 ]
}
wait_eligible() { while in_slot && ! eligible; do sleep $POLL; done; in_slot; }
summary() {                             # $1 status, $2 detail
  python3 -I - "$D" "$1" "$2" "$LABEL" "$SLOT_END" <<'EOF'
import json, sys
from pathlib import Path
d, status, detail, label, slot_end = Path(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4], int(sys.argv[5])
def load(n):
    try:
        return json.loads((d / n).read_text())
    except (OSError, ValueError):
        return None
out = {"tool": "restart_staggered.sh", "label": label, "slot_end": slot_end, "status": status, "detail": detail}
for k in ("aux", "main"):
    op = load(f"{k}_op.json")
    out[k] = None if op is None else {x: op.get(x) for x in ("old_session", "new_session", "gate_pass", "gate_waived",
                                                             "errors", "rc", "stop_command_wall", "start_reference",
                                                             "new_observed_after_s", "boundaries")}
(d / "summary.json").write_text(json.dumps(out, indent=1, sort_keys=True) + "\n")
EOF
}
fail() { log "STOP: $2"; summary "$1" "$2"; exit ${3:-1}; }
observed() {                            # $1 unit: its one observed session in session_boot's newest record
  python3 -I -c "import json, sys, glob
f = sorted(glob.glob(sys.argv[1] + '/session_boot_*.jsonl'))[-1]
u = json.loads(open(f, 'rb').read().split(b'\n')[:-1][-1])['units'][sys.argv[2]]
s = u.get('sessions') or []
assert u['status'] == 'observed' and len(s) == 1
print(s[0].split('/session_', 1)[1])" $SBD $1
}

exec 5>>$WL && flock -w $LOCK_WAIT 5 || fail stopped "aux_mem_watch's lock not obtained within $LOCK_WAIT s"
log "lock taken; slot ends $(date -u -d @$SLOT_END +%FT%TZ); label $LABEL"
systemctl is-active --quiet recorder_v4 && systemctl is-active --quiet recorder_v4_aux || fail stopped "a recorder is not active"
MAIN_OLD=$(observed recorder_v4) && AUX_OLD=$(observed recorder_v4_aux) || fail stopped "a recorder is not observed in one session"
log "main $MAIN_OLD, aux $AUX_OLD"

# 1. the aux
while :; do
  wait_eligible || fail slot_ended "the slot ended before the aux restart; nothing was restarted" 2
  python3 -I $SE --restart recorder_v4_aux --expect-session second/$AUX_OLD $PRE --report $D/aux_op.json > /dev/null
  rc=$?
  [ $rc = 0 ] && break
  [ $rc = 3 ] || fail stopped_after_aux "the aux restart failed (exit $rc, see aux_op.json); the main was not touched"
  log "aux precheck failed (nothing stopped); retrying"; sleep $POLL
done
AUX_NEW=$(field $D/aux_op.json new_session)
log "aux restarted: $AUX_OLD -> $AUX_NEW (G passed)"

# 2. the new aux's first coverage hour
H=$(python3 -I -c "import sys, time; print(time.strftime('%Y%m%d%H', time.gmtime(int(sys.argv[1].split('_')[0]))))" \
    $AUX_NEW)
until=$(( $(now) + AUX_COV_WAIT ))
while :; do
  if [ -e $COV/coverage_second_$H.json ]; then
    ST=$(python3 -I -c "import json, sys
print(((json.load(open(sys.argv[1])).get('sessions') or {}).get('session_' + sys.argv[2]) or {}).get('status'))" \
         $COV/coverage_second_$H.json $AUX_NEW)
    [ "$ST" = ok ] && break
    fail stopped_after_aux "the new aux session's first coverage hour $H is $ST; the main was not touched"
  fi
  [ "$(now)" -lt $until ] || fail stopped_after_aux "coverage_second_$H.json not written within $AUX_COV_WAIT s; the main was not touched"
  sleep $POLL
done
log "the new aux session's first coverage hour $H is ok"

# 3/4. the main, the aux rechecked immediately before its stop
while :; do
  wait_eligible || fail slot_ended "the slot ended before the main restart (the aux was restarted)" 2
  python3 -I $SE --restart recorder_v4 --expect-session dev/$MAIN_OLD --aux-session $AUX_NEW --coverage-dir $COV \
    $PRE --report $D/main_op.json > /dev/null
  rc=$?
  [ $rc = 0 ] && break
  [ $rc = 3 ] || fail stopped_after_main "the main restart failed (exit $rc, see main_op.json)"
  log "main precheck failed (nothing stopped); retrying"; sleep $POLL
done
log "main restarted: $MAIN_OLD -> $(field $D/main_op.json new_session) (G passed)"
summary done "both recorders restarted, each old session passed G"
exit 0
