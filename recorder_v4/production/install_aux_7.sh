#!/bin/bash
# Stage 1a of rev 7 (DESIGN_REV7.md; QMS #117r1, #118): start the second capture process NEXT TO the unchanged main
# recorder, which keeps capturing Binance trades (the overlap that Gate A measures).  The main recorder is not touched.
#  - /home/ubuntu/rv4_7: a verified copy of the rev 7 package (18 pins plus SHA256SUMS), read by the aux unit only;
#  - recorder_v4_aux.service: Binance trades into raw namespace "second";
#  - rv4prod_watch.py rev 7 (aux health and the aux disk guard at 4 GB; the main guard is unchanged and runs first);
#  - sync_rv4raw.sh rev 7 (uploads and prunes namespaces dev and second);
#  - bin_continuity.py and continuity_hourly.sh with an hourly cron line (:09).
# Order: every check that needs no change runs first (pins, unit syntax, Python syntax, disk).  The package copy is
# built in $A.new and moved to $A only when complete.  Each production change is backed up and recorded first (see
# change()); if a later step fails, exactly the recorded changes are undone (the aux unit is disabled, files this run
# added are moved into $L) and $L/restored.ok is written: a retry then moves that $L aside (to $L.failed_<time>;
# nothing is deleted) and starts again.  Any other leftover = STOP.
# The workstation first copies recorder_v4/package (18 files plus SHA256SUMS) and the rev 7 production files into
# /home/ubuntu/rv4_7_incoming/{package,production}.  Run as: ssh PolyBot 'bash -s' < install_aux_7.sh
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_7_incoming; A=/home/ubuntu/rv4_7; Q=/home/ubuntu/rv4_quality; L=/home/ubuntu/rv4prod_records/install_aux_7
G=/home/ubuntu/.config/gdrive/sync_rv4raw.sh; W=/usr/local/lib/rv4prod/rv4prod_watch.py
U=recorder_v4.service; AUX=recorder_v4_aux.service; CRON="9 * * * * $Q/continuity_hourly.sh >> $Q/continuity_hourly.log 2>&1"
NEW_MAN=a27fd6c81d2ff4dae31ab01a872bdc588190f532cdf413cc4664d58953e439e4
ts=$(date -u +%Y%m%dT%H%M%SZ)
stage=checks
if [ -e $L ]; then
  [ -e $L/restored.ok ] && [ ! -e $L/done ] || { echo "STOP: $L exists and is not a restored failed run" >&2; exit 1; }
  mv $L $L.failed_$ts || { echo "STOP: cannot move the failed run's records aside" >&2; exit 1; }
fi
mkdir -p -m 700 $L || exit 1
# Each production change is: back the target up (copied to a temporary name, compared byte for byte with the
# target, then renamed to <name>.before; or <name>.absent when there was no target), append the name to $L/mutated,
# then change the target.  restore() undoes only the names in $L/mutated, newest first, and only from a valid backup.
target() {
  case $1 in watch) echo $W;; sync) echo $G;; bincont) echo $Q/bin_continuity.py;;
    conthourly) echo $Q/continuity_hourly.sh;; unit) echo /etc/systemd/system/$AUX;; esac
}
backup() {                                      # $1 = name
  if [ $1 = crontab ]; then
    crontab -l > $L/crontab.tmp && crontab -l | cmp -s - $L/crontab.tmp && mv $L/crontab.tmp $L/crontab.before
    return
  fi
  local t; t=$(target $1)
  if sudo test -e $t; then
    sudo cp -p $t $L/$1.tmp && sudo cmp -s $t $L/$1.tmp && sudo mv $L/$1.tmp $L/$1.before
  else
    touch $L/$1.absent
  fi
}
change() {                                      # $1 = name: back up, record, then the caller changes the target
  backup $1 || die "backup of $1"
  echo $1 >> $L/mutated || die "record of $1"
}
restore() {                                     # put back what this run changed (records stay in $L)
  local ok=1 n t
  if [ -e $L/mutated ]; then
    if grep -qx unit $L/mutated && systemctl cat $AUX > /dev/null 2>&1; then
      sudo systemctl disable --now $AUX >> $L/restore.txt 2>&1 || ok=0
    fi
    for n in $(tac $L/mutated); do
      if [ $n = crontab ]; then
        [ -e $L/crontab.before ] && crontab $L/crontab.before || ok=0
        continue
      fi
      t=$(target $n)
      if [ -e $L/$n.before ]; then sudo cp -p $L/$n.before $t.restore && sudo mv -f $t.restore $t || ok=0
      elif [ -e $L/$n.absent ]; then ! sudo test -e $t || sudo mv $t $L/$n.added_by_run || ok=0
      else ok=0; fi
    done
    if grep -qx unit $L/mutated; then sudo systemctl daemon-reload || ok=0; fi
  fi
  [ $ok = 1 ] && date -u +%FT%TZ > $L/restored.ok
}
die() {
  echo "STOP ($stage): $*" >&2; echo "$stage: $*" >> $L/stopped.txt
  restore || true
  [ -e $L/restored.ok ] && echo "restored; a rerun may follow" >&2 || echo "RESTORE INCOMPLETE: see $L" >&2
  exit 1
}
main_inv=$(systemctl show $U -p InvocationID --value)
[ "$(systemctl is-active $U)" = active ] || die "main recorder not active"
[ "$(sha256sum $I/package/SHA256SUMS | cut -c1-64)" = "$NEW_MAN" ] || die "incoming manifest is not rev 7"
(cd $I/package && sha256sum -c --quiet SHA256SUMS) && [ "$(wc -l < $I/package/SHA256SUMS)" = "18" ] \
  || die "incoming package pins"
for f in recorder_v4_aux.service rv4prod_watch.py sync_rv4raw.sh bin_continuity.py continuity_hourly.sh; do
  [ -f $I/production/$f ] || die "incoming production/$f missing"
done
sudo systemd-analyze verify $I/production/$AUX > $L/verify.txt 2>&1 || die "aux unit does not verify ($L/verify.txt)"
python3 -I -c "import ast, sys; [ast.parse(open(f).read(), f) for f in sys.argv[1:]]" $I/production/rv4prod_watch.py \
  $I/production/bin_continuity.py $I/package/rv4_aux.py || die "python syntax"
bash -n $I/production/sync_rv4raw.sh && bash -n $I/production/continuity_hourly.sh || die "shell syntax"
free=$(df -B1 --output=avail / | tail -1 | tr -d ' ')
[ "$free" -ge 6000000000 ] || die "less than 6 GB free"
if [ -e $A ]; then                              # left by a restored earlier run: reuse only if it verifies as rev 7
  [ "$(sha256sum $A/SHA256SUMS 2>/dev/null | cut -c1-64)" = "$NEW_MAN" ] && (cd $A && sha256sum -c --quiet SHA256SUMS) \
    || die "$A exists and is not a verified rev 7 copy"
else
  stage=copy
  [ ! -e $A.new ] || mv $A.new $A.new.failed_$ts || die "cannot move an old $A.new aside"
  mkdir -m 755 $A.new $A.new/reference_v3 || die "rv4_7 directories"
  (cd $I/package && for f in $(awk '{print $2}' SHA256SUMS | tr -d '*') SHA256SUMS; do
     install -m 644 "$f" "$A.new/$f" || exit 1; done) || die "rv4_7 copy (partial copy left in $A.new)"
  [ "$(sha256sum $A.new/SHA256SUMS | cut -c1-64)" = "$NEW_MAN" ] && (cd $A.new && sha256sum -c --quiet SHA256SUMS) \
    && [ "$(wc -l < $A.new/SHA256SUMS)" = "18" ] || die "rv4_7 pins (copy left in $A.new)"
  mv $A.new $A || die "rv4_7 rename"
fi
# --- production files (each backed up and recorded before it is changed)
stage=prod
change watch; sudo install -m 644 -o root -g root $I/production/rv4prod_watch.py $W || die "watchdog"
change sync; install -m "$(stat -c %a $G)" $I/production/sync_rv4raw.sh $G.new && mv $G.new $G || die "sync script"
change bincont; install -m 644 $I/production/bin_continuity.py $Q/bin_continuity.py || die "bin_continuity"
change conthourly; install -m 755 $I/production/continuity_hourly.sh $Q/continuity_hourly.sh || die "continuity_hourly"
change unit; sudo install -m 644 -o root -g root $I/production/$AUX /etc/systemd/system/$AUX \
  && sudo systemctl daemon-reload || die "aux unit"
# --- start aux
stage=start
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
# --- hourly continuity (cron, ubuntu); never twice
change crontab                                  # the new table is built from the verified backup, never a live read
(grep -vxF "$CRON" $L/crontab.before; [ $? -le 1 ] || exit 1; echo "$CRON") > $L/crontab.new || die "cron candidate"
cmp -s <(grep -vxF "$CRON" $L/crontab.before) <(grep -vxF "$CRON" $L/crontab.new) \
  && [ "$(grep -cxF "$CRON" $L/crontab.new)" = 1 ] || die "cron candidate does not keep every existing line"
crontab $L/crontab.new || die "cron install"
crontab -l | cmp -s - $L/crontab.new || die "installed crontab differs from the candidate"
[ "$(systemctl show $U -p InvocationID --value)" = "$main_inv" ] || die "the main recorder's invocation changed (INCIDENT)"
date -u +%FT%TZ > $L/done
echo "aux running: session $(basename $sess); main recorder untouched; records in $L"
