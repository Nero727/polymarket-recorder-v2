#!/bin/bash
# Deploy recorder v4 revision 6f (QMS #109 APPROVE, procedure E1-E6), at the moment the operator chose.
# Refuses unless it runs 90-180 s after a window start, outside the first window of an hour (hourly chunk rotation),
# with fresh healthy watchdog data, >= 5 GB free, the production baseline, a verified 6f stage and 6e rollback copies.
# Stops ONLY recorder_v4 (the watchdog stays), requires a clean stop (normal exit, old session clean, accounting
# closed, no unfinalised or failed chunk), swaps the five files atomically, verifies all 16 installed pins, starts
# once and verifies the new session's runtime source hashes.  Anything unexpected = STOP with the recorder in a
# stated state; it never rolls back automatically (rollback_6f.sh, after quiescence).  Records in $L.
# Run as: ssh PolyBot 'bash -s' < deploy_6f.sh
set -u -o pipefail
umask 077
R=/home/ubuntu/rv4; S=/home/ubuntu/rv4_6f_stage; B=/home/ubuntu/rv4_6e_rollback; L=/home/ubuntu/rv4prod_records/deploy_6f
RAW=/srv/rv4prod/raw/dev; U=recorder_v4.service
NEW_MAN=09b5e4378097f11acc9ba2dcc38dc6f8b642e1fc8160967501eb50579a0fa94a
OLD_MAN=8eeb80b05e42ab8c3a6cf7b3fefd83d5af8843e0c62d8a9f885ed8b1e8805e1b
FILES="book_poller.py raw_capture.py test_recorder_v4.py SPEC_V4.md"
[ ! -e $L ] || { echo "STOP: $L exists (run once)" >&2; exit 1; }
mkdir -m 700 $L || exit 1
die() { echo "STOP: $*" >&2; echo "$*" >> $L/stopped.txt; echo "recorder_v4: $(systemctl is-active $U)" >> $L/stopped.txt; exit 1; }
# --- E3 timing
now=$(date +%s); into=$(( now % 900 ))
echo "now=$now into_window_s=$into" > $L/timing.txt
[ $into -ge 90 ] && [ $into -le 180 ] || die "not 90-180 s into a window ($into s); nothing changed"
[ $(( now % 3600 / 900 )) -ne 0 ] || die "first window of the hour (hourly rotation); nothing changed"
# --- E3 prechecks
[ "$(systemctl is-active $U)" = active ] || die "recorder_v4 not active; nothing changed"
[ "$(systemctl is-active recorder_v2.service)" = inactive ] || die "recorder_v2 not inactive; nothing changed"
[ "$(systemctl is-active trades_sidecar.service)" = active ] || die "trades_sidecar not active; nothing changed"
[ "$(systemctl is-active rv4prod-watch.timer)" = active ] || die "watchdog timer not active; nothing changed"
free=$(df -B1 --output=avail / | tail -1 | tr -d ' ')
[ "$free" -ge 5000000000 ] || die "less than 5 GB free; nothing changed"
sudo bash -c 'tail -n 1 $(ls -1 /var/lib/rv4prod_health/health_*.jsonl | tail -1)' | python3 -I -c "import json, sys, time
r = json.loads(sys.stdin.read())
ok = time.time() - r['t'] < 180 and r['unit'].get('ActiveState') == 'active' and not r.get('guard') \
     and not any(r['mem_events'].get(k) for k in ('oom', 'oom_kill'))
sys.exit(0 if ok else 1)" || die "watchdog health not fresh and healthy; nothing changed"
[ "$(sha256sum $S/SHA256SUMS | cut -c1-64)" = "$NEW_MAN" ] && (cd $S && sha256sum -c --quiet SHA256SUMS) \
  || die "staged 6f does not verify; nothing changed"
[ "$(sha256sum $R/SHA256SUMS | cut -c1-64)" = "$OLD_MAN" ] && (cd $R && sha256sum -c --quiet SHA256SUMS) \
  || die "installed package is not a verified 6e; nothing changed"
for f in $FILES SHA256SUMS; do cmp -s $B/$f $R/$f || die "rollback copy of $f differs; nothing changed"; done
sess_old=$(sudo bash -c "ls -1dt $RAW/session_* | head -1")
{ systemctl show $U -p InvocationID -p MainPID -p NRestarts -p ExecMainStartTimestamp; echo "session=$sess_old";
  echo "free_b=$free"; } > $L/before.txt
# --- E4 stop recorder_v4 only
date -u +%s.%N > $L/stop_issued
sudo systemctl stop $U; rc=$?
date -u +%s.%N > $L/stop_returned
systemctl show $U -p ActiveState -p SubState -p Result -p ExecMainCode -p ExecMainStatus -p NRestarts > $L/after_stop.txt
[ $rc -eq 0 ] && grep -qx "ActiveState=inactive" $L/after_stop.txt && grep -qx "Result=success" $L/after_stop.txt \
  && grep -qx "ExecMainStatus=0" $L/after_stop.txt || die "stop was not a normal exit (INCIDENT; recorder stopped)"
procs=/sys/fs/cgroup/system.slice/$U/cgroup.procs
[ ! -e $procs ] || [ -z "$(cat $procs)" ] || die "processes remain in the unit (INCIDENT; recorder stopped)"
sudo python3 -I - "$sess_old" > $L/old_session_check.json <<'PY' || die "old session did not close cleanly (INCIDENT; recorder stopped)"
import json, sys
m = json.load(open(sys.argv[1] + "/session_manifest.json"))
acc = (m.get("final_sink_status") or {}).get("accounting") or {}
poll = m.get("book_poller_summary") or {}
out = {"clean": m.get("clean"), "cleanup_errors": m.get("cleanup_errors"), "stopped_wall": m.get("stopped_wall"),
       "accounting_closes": bool(acc) and all(v.get("closes") for v in acc.values()), "poll_closes": poll.get("closes")}
print(json.dumps(out))
sys.exit(0 if out["clean"] is True and not out["cleanup_errors"] and out["accounting_closes"] and out["poll_closes"] else 1)
PY
left=$(sudo find "$sess_old" \( -name '*.part' -o -name '*.tmp' -o -name '*.failed.manifest.json' \) | wc -l)
echo "unfinalised_or_failed=$left" >> $L/after_stop.txt
[ "$left" = "0" ] || die "unfinalised or failed chunks remain (INCIDENT; recorder stopped)"
# --- E5 install while stopped, then start once
for f in $FILES SHA256SUMS; do
  install -m 644 $S/$f $R/.$f.6f-new && mv -f $R/.$f.6f-new $R/$f || die "install $f (recorder stopped; use rollback_6f.sh)"
done
[ "$(sha256sum $R/SHA256SUMS | cut -c1-64)" = "$NEW_MAN" ] && (cd $R && sha256sum -c --quiet SHA256SUMS) \
  || die "installed 6f pins do not verify (recorder stopped; use rollback_6f.sh)"
date -u +%s.%N > $L/start_issued
sudo systemctl start $U || die "start failed (recorder stopped; use rollback_6f.sh)"
sleep 20
systemctl show $U -p ActiveState -p SubState -p NRestarts -p InvocationID -p ConditionResult -p ExecMainStartTimestamp \
  > $L/after_start.txt
grep -qx "ActiveState=active" $L/after_start.txt || die "not active 20 s after start (use rollback_6f.sh after quiescence)"
sess_new=$(sudo bash -c "ls -1dt $RAW/session_* | head -1")
[ "$sess_new" != "$sess_old" ] || die "no new session directory"
sudo python3 -I - "$sess_new" "$R" > $L/new_session_check.json <<'PY' || die "new session runtime sources are not 6f"
import hashlib, json, sys
m = json.load(open(sys.argv[1] + "/session_manifest.json"))
pins = {l.split()[1].lstrip("*"): l.split()[0] for l in open(sys.argv[2] + "/SHA256SUMS")}
src = m.get("sources_sha256") or {}
out = {"session": sys.argv[1].rsplit("/", 1)[-1], "sources_match_pins": {n: src.get(n) == pins.get(n) for n in src}}
print(json.dumps(out))
sys.exit(0 if out["sources_match_pins"] and all(out["sources_match_pins"].values()) else 1)
PY
echo "session_old=$sess_old session_new=$sess_new" >> $L/after_start.txt
echo "deployed 6f: new session $(basename $sess_new); records in $L"
