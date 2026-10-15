#!/bin/bash
# Deploy recorder v4 rev 7 to the MAIN recorder (stage 1 step 2; DESIGN_REV7.md; QMS #117, #117r1).
# The 6f/6g procedure (QMS #109 E1-E6), plus:
#  1. Gate A first, from the hourly continuity reports and the watchdog: the aux process has captured Binance trades
#     for >= 2 complete hours next to the main recorder, missed none of main's trade ids, and its delay is not worse.
#  2. The main unit gains --no-binance-trades (the aux process carries them from now on).
#  3. The narrow transition exception for the running 6f build's known stop artefact (QMS #117 (c)): an exit 3 /
#     "RAW SESSION NOT CLEAN" stop is accepted only when the journal shows that the ONLY false producer steps are
#     "stop BIN_TRADE" and/or "stop POLYBOLT", the final producers check is true, errors are empty, every stream's
#     accounting closes with nothing dropped, unwritten or failed, and the unit is inactive with an empty cgroup.  The
#     unclean label stays in the records, and every finalised chunk of the old session is verified against its
#     manifest after the restart (a mismatch is recorded as an INCIDENT).
# Anything unexpected = STOP with the recorder in a stated state; never rolls back automatically (rollback_7.sh).
# Run as: ssh PolyBot 'bash -s' < deploy_7.sh
set -u -o pipefail
echo "STOP: stage 1b (the handoff) is not reviewed yet (QMS #118 R3, R4, R7, R8, R9); this script is inert" >&2
exit 1
umask 077
R=/home/ubuntu/rv4; S=/home/ubuntu/rv4_7; B=/home/ubuntu/rv4_6f_rollback7; L=/home/ubuntu/rv4prod_records/deploy_7
I=/home/ubuntu/rv4_7_incoming; Q=/home/ubuntu/rv4_quality
RAW=/srv/rv4prod/raw/dev; U=recorder_v4.service; AUX=recorder_v4_aux.service
NEW_MAN=c86d14cfd4a41905422c0be75526798d7f5ad30b690fe45c226f4a9d16785b50
OLD_MAN=09b5e4378097f11acc9ba2dcc38dc6f8b642e1fc8160967501eb50579a0fa94a
FILES="make_v4.py recorder_v4_proposed.py test_recorder_v4.py rv4_aux.py test_rv4_aux.py"
[ ! -e $L ] || { echo "STOP: $L exists (run once)" >&2; exit 1; }
mkdir -m 700 $L || exit 1
die() { echo "STOP: $*" >&2; echo "$*" >> $L/stopped.txt; echo "recorder_v4: $(systemctl is-active $U)" >> $L/stopped.txt; exit 1; }
# --- timing
now=$(date +%s); into=$(( now % 900 ))
echo "now=$now into_window_s=$into" > $L/timing.txt
[ $into -ge 90 ] && [ $into -le 180 ] || die "not 90-180 s into a window ($into s); nothing changed"
[ $(( now % 3600 / 900 )) -ne 0 ] || die "first window of the hour (hourly rotation); nothing changed"
# --- Gate A (QMS #117r1 S1-R4)
[ "$(systemctl is-active $AUX)" = active ] || die "aux not active; nothing changed"
[ "$(systemctl show $AUX -p NRestarts --value)" = 0 ] || die "aux has restarted; nothing changed"
python3 -I - "$Q/continuity" > $L/gate_a.json <<'PY' || die "Gate A not passed; nothing changed"
import glob, json, sys
reps = [json.load(open(p)) for p in sorted(glob.glob(sys.argv[1] + "/continuity_*.json"))]
both = [r for r in reps if r.get("overlap") and r["namespaces"]["second"].get("trades") and r["namespaces"]["dev"].get("trades")]
last = both[-2:]
ok = len(last) == 2
rows = []
for r in last:
    s, d = r["namespaces"]["second"], r["namespaces"]["dev"]
    row = {"hour": r["hour"], "missing_in_second": r["overlap"]["missing_in_second"], "status": r["status"],
           "p99_second": s["delay_ms"]["p99"], "p99_dev": d["delay_ms"]["p99"], "max_second": s["delay_ms"]["max"]}
    row["pass"] = (row["missing_in_second"] == 0 and r["status"] == "OK" and row["p99_second"] <= row["p99_dev"] + 50
                   and row["max_second"] <= 10000)
    ok = ok and row["pass"]
    rows.append(row)
print(json.dumps({"gate_a": ok, "hours": rows}))
sys.exit(0 if ok else 1)
PY
sudo bash -c 'tail -n 1 $(ls -1 /var/lib/rv4prod_health/health_*.jsonl | tail -1)' | python3 -I -c "import json, sys, time
r = json.loads(sys.stdin.read())
a = r.get('aux') or {}
ok = time.time() - r['t'] < 180 and r['unit'].get('ActiveState') == 'active' and not r.get('guard') \
     and not any(r['mem_events'].get(k) for k in ('oom', 'oom_kill')) and a.get('unit', {}).get('ActiveState') == 'active' \
     and int(a.get('mem_peak') or 0) < 150 * 2**20 and not a.get('guard')
sys.exit(0 if ok else 1)" || die "watchdog health (main and aux) not fresh and healthy; nothing changed"
avail=$(awk '/MemAvailable/ {print $2 * 1024}' /proc/meminfo)
[ "$avail" -ge 400000000 ] || die "less than 400 MB available memory; nothing changed"
# --- prechecks (6f/6g)
[ "$(systemctl is-active $U)" = active ] || die "recorder_v4 not active; nothing changed"
[ "$(systemctl is-active recorder_v2.service)" = inactive ] || die "recorder_v2 not inactive; nothing changed"
[ "$(systemctl is-active trades_sidecar.service)" = active ] || die "trades_sidecar not active; nothing changed"
[ "$(systemctl is-active rv4prod-watch.timer)" = active ] || die "watchdog timer not active; nothing changed"
free=$(df -B1 --output=avail / | tail -1 | tr -d ' ')
[ "$free" -ge 5000000000 ] || die "less than 5 GB free; nothing changed"
[ "$(sha256sum $S/SHA256SUMS | cut -c1-64)" = "$NEW_MAN" ] && (cd $S && sha256sum -c --quiet SHA256SUMS) \
  || die "the rev 7 copy does not verify; nothing changed"
[ "$(sha256sum $R/SHA256SUMS | cut -c1-64)" = "$OLD_MAN" ] && (cd $R && sha256sum -c --quiet SHA256SUMS) \
  || die "installed package is not a verified 6f; nothing changed"
grep -q -- "--no-binance-trades" $I/production/recorder_v4.service || die "the rev 7 main unit lacks --no-binance-trades"
# rollback copies: the 6f files that exist, the 6f manifest, the 6f unit
mkdir -m 700 $B || die "rollback directory exists"
for f in $FILES SHA256SUMS; do [ -e $R/$f ] && { cp -p $R/$f $B/$f || die "rollback copy $f"; }; done
cp -p /etc/systemd/system/$U $B/$U || die "rollback copy of the unit"
sess_old=$(sudo bash -c "ls -1dt $RAW/session_* | head -1")
{ systemctl show $U -p InvocationID -p MainPID -p NRestarts -p ExecMainStartTimestamp; echo "session=$sess_old";
  echo "free_b=$free"; echo "avail_b=$avail"; } > $L/before.txt
# --- stop recorder_v4 only
date -u +%s.%N > $L/stop_issued
since=$(date -u +'%Y-%m-%d %H:%M:%S')
sudo systemctl stop $U; rc=$?
date -u +%s.%N > $L/stop_returned
systemctl show $U -p ActiveState -p SubState -p Result -p ExecMainCode -p ExecMainStatus -p NRestarts > $L/after_stop.txt
procs=/sys/fs/cgroup/system.slice/$U/cgroup.procs
[ $rc -eq 0 ] && grep -qx "ActiveState=inactive" $L/after_stop.txt || die "stop failed or unit still active (INCIDENT)"
[ ! -e $procs ] || [ -z "$(cat $procs)" ] || die "processes remain in the unit (INCIDENT; recorder stopped)"
exception=no
if ! { grep -qx "Result=success" $L/after_stop.txt && grep -qx "ExecMainStatus=0" $L/after_stop.txt; }; then
  grep -qx "ExecMainStatus=3" $L/after_stop.txt || die "stop exit status is not 0 or 3 (INCIDENT; recorder stopped)"
  sudo journalctl -u $U --since "$since" -o cat --no-pager > $L/stop_journal.txt
  python3 -I - $L/stop_journal.txt > $L/transition_exception.json <<'PY' || die "unclean stop outside the 6f transition exception (INCIDENT; recorder stopped)"
import json, sys
lines = [l for l in open(sys.argv[1]) if '"RAW SESSION NOT CLEAN"' in l]
if len(lines) != 1:
    print(json.dumps({"ok": False, "why": f"{len(lines)} RAW SESSION NOT CLEAN lines"})); sys.exit(1)
d = json.loads(lines[0][lines[0].index("{"):])
ps, st = d.get("producers_stopped") or {}, d.get("status") or {}
false = sorted(k for k, v in ps.items() if v is not True)
acc = st.get("accounting") or {}
checks = {"false_steps_whitelisted": bool(false) and set(false) <= {"stop BIN_TRADE", "stop POLYBOLT"},
          "producers_true": ps.get("producers") is True, "errors_empty": d.get("errors") == {},
          "sink_closed": st.get("state") == "closed",
          "accounting_closes": bool(acc) and all(v.get("closes") for v in acc.values()),
          "nothing_lost": all(not st.get(k) for k in ("dropped", "unwritten", "failures", "internal", "rejected_after_close"))}
print(json.dumps({"ok": all(checks.values()), "false_steps": false, "checks": checks}))
sys.exit(0 if all(checks.values()) else 1)
PY
  exception=yes
fi
echo "transition_exception=$exception" >> $L/after_stop.txt
sudo python3 -I - "$sess_old" "$exception" > $L/old_session_check.json <<'PY' || die "old session did not close as required (INCIDENT; recorder stopped)"
import json, sys
m = json.load(open(sys.argv[1] + "/session_manifest.json"))
acc = (m.get("final_sink_status") or {}).get("accounting") or {}
poll = m.get("book_poller_summary") or {}
out = {"clean": m.get("clean"), "cleanup_errors": m.get("cleanup_errors"), "stopped_wall": m.get("stopped_wall"),
       "accounting_closes": bool(acc) and all(v.get("closes") for v in acc.values()), "poll_closes": poll.get("closes"),
       "transition_exception": sys.argv[2]}
print(json.dumps(out))
clean_ok = out["clean"] is True or (sys.argv[2] == "yes" and out["clean"] is False)
sys.exit(0 if clean_ok and not out["cleanup_errors"] and out["accounting_closes"] and out["poll_closes"] else 1)
PY
left=$(sudo find "$sess_old" \( -name '*.part' -o -name '*.tmp' -o -name '*.failed.manifest.json' \) | wc -l)
echo "unfinalised_or_failed=$left" >> $L/after_stop.txt
[ "$left" = "0" ] || die "unfinalised or failed chunks remain (INCIDENT; recorder stopped)"
# --- install while stopped (package files and the unit), then start once
for f in $FILES SHA256SUMS; do
  install -m 644 $S/$f $R/.$f.7-new && mv -f $R/.$f.7-new $R/$f || die "install $f (recorder stopped; use rollback_7.sh)"
done
[ "$(sha256sum $R/SHA256SUMS | cut -c1-64)" = "$NEW_MAN" ] && (cd $R && sha256sum -c --quiet SHA256SUMS) \
  || die "installed rev 7 pins do not verify (recorder stopped; use rollback_7.sh)"
sudo install -m 644 -o root -g root $I/production/recorder_v4.service /etc/systemd/system/$U \
  && sudo systemctl daemon-reload || die "unit install (recorder stopped; use rollback_7.sh)"
date -u +%s.%N > $L/start_issued
sudo systemctl start $U || die "start failed (recorder stopped; use rollback_7.sh)"
sleep 20
systemctl show $U -p ActiveState -p SubState -p NRestarts -p InvocationID -p ConditionResult -p ExecMainStartTimestamp \
  > $L/after_start.txt
grep -qx "ActiveState=active" $L/after_start.txt || die "not active 20 s after start (use rollback_7.sh after quiescence)"
sess_new=$(sudo bash -c "ls -1dt $RAW/session_* | head -1")
[ "$sess_new" != "$sess_old" ] || die "no new session directory"
sudo python3 -I - "$sess_new" "$R" > $L/new_session_check.json <<'PY' || die "new session runtime sources are not rev 7, or trades still on"
import json, sys
m = json.load(open(sys.argv[1] + "/session_manifest.json"))
pins = {l.split()[1].lstrip("*"): l.split()[0] for l in open(sys.argv[2] + "/SHA256SUMS")}
src = m.get("sources_sha256") or {}
out = {"session": sys.argv[1].rsplit("/", 1)[-1], "sources_match_pins": {n: src.get(n) == pins.get(n) for n in src},
       "binance_trades": (m.get("args") or {}).get("binance_trades")}
print(json.dumps(out))
sys.exit(0 if out["sources_match_pins"] and all(out["sources_match_pins"].values()) and out["binance_trades"] is False else 1)
PY
echo "session_old=$sess_old session_new=$sess_new" >> $L/after_start.txt
echo "deployed rev 7 (main): new session $(basename $sess_new); transition exception $exception"
# --- after the restart: every finalised chunk of the old session against its manifest
sudo python3 -I - "$sess_old" > $L/old_session_chunks.json <<'PY' || echo "INCIDENT: an old-session chunk does not verify; see $L/old_session_chunks.json" | tee -a $L/INCIDENT.txt
import glob, hashlib, json, os, sys
bad, n = [], 0
for mp in sorted(glob.glob(sys.argv[1] + "/*.manifest.json")):
    if mp.endswith("session_manifest.json") or ".failed." in mp or ".recovered." in mp:
        continue
    m = json.load(open(mp))
    p = os.path.join(sys.argv[1], m["gz"])
    if not os.path.exists(p):
        continue                                           # already uploaded and pruned (md5-verified on Drive)
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    n += 1
    if h.hexdigest() != m["gz_sha256"]:
        bad.append(m["gz"])
print(json.dumps({"verified": n, "mismatches": bad}))
sys.exit(1 if bad else 0)
PY
echo "records in $L"
