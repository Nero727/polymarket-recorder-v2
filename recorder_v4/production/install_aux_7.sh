#!/bin/bash
# Stage 1 step 1 of rev 7 (DESIGN_REV7.md; QMS #117r1): start the second capture process NEXT TO the unchanged main
# recorder, which keeps capturing Binance trades (the overlap that Gate A measures).  The main recorder is not touched.
#  - /home/ubuntu/rv4_7: a verified copy of the rev 7 package (18 pins), read by the aux unit only;
#  - recorder_v4_aux.service: Binance trades into raw namespace "second";
#  - rv4prod_watch.py rev 7 (aux health and the aux disk guard at 4 GB; the main guard is unchanged);
#  - sync_rv4raw.sh rev 7 (uploads and prunes namespaces dev and second);
#  - bin_continuity.py and continuity_hourly.sh with an hourly cron line (:09).
# Every replaced file is kept in $L first.  Anything unexpected = STOP (the main recorder is never touched).
# The workstation first copies recorder_v4/package (18 files) and the rev 7 production files into
# /home/ubuntu/rv4_7_incoming/{package,production}.  Run as: ssh PolyBot 'bash -s' < install_aux_7.sh
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_7_incoming; A=/home/ubuntu/rv4_7; Q=/home/ubuntu/rv4_quality; L=/home/ubuntu/rv4prod_records/install_aux_7
G=/home/ubuntu/.config/gdrive/sync_rv4raw.sh; W=/usr/local/lib/rv4prod/rv4prod_watch.py
U=recorder_v4.service; AUX=recorder_v4_aux.service
NEW_MAN=c86d14cfd4a41905422c0be75526798d7f5ad30b690fe45c226f4a9d16785b50
[ ! -e $L ] || { echo "STOP: $L exists (run once)" >&2; exit 1; }
mkdir -p -m 700 $L || exit 1
die() { echo "STOP: $*" >&2; echo "$*" >> $L/stopped.txt; exit 1; }
main_inv=$(systemctl show $U -p InvocationID --value)
[ "$(systemctl is-active $U)" = active ] || die "main recorder not active; nothing changed"
[ ! -e $A ] || die "$A exists; nothing changed"
[ "$(sha256sum $I/package/SHA256SUMS | cut -c1-64)" = "$NEW_MAN" ] || die "incoming manifest is not rev 7; nothing changed"
(cd $I/package && sha256sum -c --quiet SHA256SUMS) || die "incoming package pins; nothing changed"
for f in recorder_v4_aux.service rv4prod_watch.py sync_rv4raw.sh bin_continuity.py continuity_hourly.sh; do
  [ -f $I/production/$f ] || die "incoming production/$f missing; nothing changed"
done
free=$(df -B1 --output=avail / | tail -1 | tr -d ' ')
[ "$free" -ge 6000000000 ] || die "less than 6 GB free; nothing changed"
# --- the rev 7 copy (world-readable: the aux unit reads it through its sandbox bind mount)
mkdir -m 755 $A $A/reference_v3 || die "rv4_7 directories"
(cd $I/package && for f in $(awk '{print $2}' SHA256SUMS | tr -d '*'); do install -m 644 "$f" "$A/$f" || exit 1; done) \
  || die "rv4_7 copy"
(cd $A && sha256sum -c --quiet SHA256SUMS) && [ "$(wc -l < $A/SHA256SUMS)" = "18" ] || die "rv4_7 pins"
# --- production files (keeping the replaced ones)
sudo cp -p $W $L/rv4prod_watch.py.before && cp -p $G $L/sync_rv4raw.sh.before && crontab -l > $L/crontab.before \
  || die "backups"
sudo install -m 644 -o root -g root $I/production/rv4prod_watch.py $W || die "watchdog"
install -m "$(stat -c %a $G)" $I/production/sync_rv4raw.sh $G.new && mv $G.new $G || die "sync script"
install -m 644 $I/production/bin_continuity.py $Q/bin_continuity.py && install -m 755 $I/production/continuity_hourly.sh \
  $Q/continuity_hourly.sh || die "continuity tools"
sudo install -m 644 -o root -g root $I/production/$AUX /etc/systemd/system/$AUX && sudo systemctl daemon-reload \
  || die "aux unit"
sudo systemd-analyze verify /etc/systemd/system/$AUX > $L/verify.txt 2>&1; echo $? > $L/verify.exit
# --- start aux
sudo systemctl enable --now $AUX || die "aux start"
sleep 20
systemctl show $AUX -p ActiveState -p SubState -p NRestarts -p ExecMainStartTimestamp > $L/aux_after_start.txt
grep -qx "ActiveState=active" $L/aux_after_start.txt || die "aux not active 20 s after start"
sess=$(sudo bash -c "ls -1dt /srv/rv4prod/raw/second/session_* 2>/dev/null | head -1")
[ -n "$sess" ] || die "no aux session directory"
sudo python3 -I - "$sess" "$A" > $L/aux_session_check.json <<'PY' || die "aux session manifest does not match the rev 7 copy"
import json, sys
m = json.load(open(sys.argv[1] + "/session_manifest.json"))
pins = {l.split()[1].lstrip("*"): l.split()[0] for l in open(sys.argv[2] + "/SHA256SUMS")}
src = m.get("sources_sha256") or {}
aux = m.get("aux") or {}
out = {"session": sys.argv[1].rsplit("/", 1)[-1], "sources_match": {n: src.get(n) == pins.get(n) for n in src},
       "aux_source_matches": aux.get("source_sha256") == pins.get("rv4_aux.py"), "stage": aux.get("stage"),
       "components": aux.get("components")}
print(json.dumps(out))
ok = out["sources_match"] and all(out["sources_match"].values()) and out["aux_source_matches"] and out["stage"] == 1 \
     and (out["components"] or {}).get("binance_trades") is True and not (out["components"] or {}).get("pm")
sys.exit(0 if ok else 1)
PY
# --- hourly continuity (cron, ubuntu)
(crontab -l; echo "9 * * * * $Q/continuity_hourly.sh >> $Q/continuity_hourly.log 2>&1") | crontab - || die "cron"
[ "$(systemctl show $U -p InvocationID --value)" = "$main_inv" ] || die "the main recorder's invocation changed (INCIDENT)"
echo "aux running: session $(basename $sess); main recorder untouched; records in $L"
