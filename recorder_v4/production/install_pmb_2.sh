#!/bin/bash
# Stage 2 of rev 7 (DESIGN_REV7.md revision 3; QMS #120): the aux process gains an independent Polymarket backup
# connection (stream pmb in namespace "second") and an hourly compaction dry run.  The main recorder is not touched;
# nothing is deleted or uploaded for the backup stream.
#  - /home/ubuntu/rv4_7b: a verified copy of the stage 2 package (18 pins plus SHA256SUMS), read by the aux unit only
#    (the stage 1 copy /home/ubuntu/rv4_7 stays, as the restore target);
#  - recorder_v4_aux.service stage 2: rv4_7b, --pm-backup, start condition 6 GB; aux is restarted once (the Binance
#    trade copy pauses for seconds; the main recorder captures Binance trades and Polymarket throughout);
#  - rv4prod_watch.py stage 2 (aux guard at 6 GB, pmb_local_bytes; the main guard is unchanged and runs first);
#  - sync_rv4raw.sh stage 2 (pmb_* neither uploaded nor pruned);
#  - pmb_ref.py (/usr/local/lib/rv4prod) and pmb_ref_hourly.sh with an hourly cron line (:25).
# Order and recovery as install_aux_7.sh (QMS #118r3): every check that needs no change first; the package copy built
# in $A.new and renamed when complete; each production change backed up (validated) and recorded before it is made;
# on failure exactly the recorded changes are undone, the aux unit file is put back and aux restarted on it, and
# $L/restored.ok is written; a rerun moves such a $L aside (nothing deleted); any other leftover = STOP.
# The workstation first copies recorder_v4/package (18 files plus SHA256SUMS) and the stage 2 production files into
# /home/ubuntu/rv4_7b_incoming/{package,production}.  Run as: bash /home/ubuntu/rv4_7b_incoming/production/install_pmb_2.sh
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_7b_incoming; A=/home/ubuntu/rv4_7b; Q=/home/ubuntu/rv4_quality; L=/home/ubuntu/rv4prod_records/install_pmb_2
G=/home/ubuntu/.config/gdrive/sync_rv4raw.sh; W=/usr/local/lib/rv4prod/rv4prod_watch.py; P=/usr/local/lib/rv4prod/pmb_ref.py
U=recorder_v4.service; AUX=recorder_v4_aux.service; CRON="25 * * * * $Q/pmb_ref_hourly.sh"
RAW2=/srv/rv4prod/raw/second
NEW_MAN=98d791be66e8e0ba32b9beab4e1b8a4bc2b9c7b4d0905dd2c7cc7e01a8879bca
ts=$(date -u +%Y%m%dT%H%M%SZ)
stage=checks
if [ -e $L ]; then
  [ -e $L/restored.ok ] && [ ! -e $L/done ] || { echo "STOP: $L exists and is not a restored failed run" >&2; exit 1; }
  mv $L $L.failed_$ts || { echo "STOP: cannot move the failed run's records aside" >&2; exit 1; }
fi
mkdir -p -m 700 $L || exit 1
target() {
  case $1 in watch) echo $W;; sync) echo $G;; pmbref) echo $P;; pmbhourly) echo $Q/pmb_ref_hourly.sh;;
    unit) echo /etc/systemd/system/$AUX;; esac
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
    if grep -qx unit $L/mutated; then          # aux back on the restored stage 1 unit
      sudo systemctl daemon-reload && sudo systemctl restart $AUX >> $L/restore.txt 2>&1 || ok=0
    fi
  fi
  [ $ok = 1 ] && date -u +%FT%TZ > $L/restored.ok
}
die() {
  echo "STOP ($stage): $*" >&2; echo "$stage: $*" >> $L/stopped.txt
  restore || true
  [ -e $L/restored.ok ] && echo "restored; a rerun may follow" >&2 || echo "RESTORE INCOMPLETE: see $L" >&2
  exit 1
}
trap 'die "interrupted by a signal"' INT TERM HUP     # QMS #121: every handled way out restores (not SIGKILL or a host failure)
trap '[ -e $L/done ] || [ -e $L/stopped.txt ] || die "unexpected exit"' EXIT
main_inv=$(systemctl show $U -p InvocationID --value)
[ "$(systemctl is-active $U)" = active ] || die "main recorder not active"
[ "$(systemctl is-active $AUX)" = active ] || die "aux (stage 1) not active"
[ "$(sha256sum $I/package/SHA256SUMS | cut -c1-64)" = "$NEW_MAN" ] || die "incoming manifest is not rev 7 stage 2"
(cd $I/package && sha256sum -c --quiet SHA256SUMS) && [ "$(wc -l < $I/package/SHA256SUMS)" = "18" ] \
  || die "incoming package pins"
for f in recorder_v4_aux.service rv4prod_watch.py sync_rv4raw.sh pmb_ref.py pmb_ref_hourly.sh; do
  [ -f $I/production/$f ] || die "incoming production/$f missing"
done
grep -q -- "--pm-backup" $I/production/$AUX && grep -q "$A/rv4_aux.py" $I/production/$AUX \
  || die "incoming aux unit is not the stage 2 unit"
sudo systemd-analyze verify $I/production/$AUX > $L/verify.txt 2>&1 || die "aux unit does not verify ($L/verify.txt)"
python3 -I -c "import ast, sys; [ast.parse(open(f).read(), f) for f in sys.argv[1:]]" $I/production/rv4prod_watch.py \
  $I/production/pmb_ref.py $I/package/rv4_aux.py || die "python syntax"
bash -n $I/production/sync_rv4raw.sh && bash -n $I/production/pmb_ref_hourly.sh || die "shell syntax"
free=$(df -B1 --output=avail / | tail -1 | tr -d ' ')
[ "$free" -ge 8000000000 ] || die "less than 8 GB free"
if [ -e $A ]; then                              # left by a restored earlier run: reuse only if it verifies
  [ "$(sha256sum $A/SHA256SUMS 2>/dev/null | cut -c1-64)" = "$NEW_MAN" ] && (cd $A && sha256sum -c --quiet SHA256SUMS) \
    || die "$A exists and is not a verified stage 2 copy"
else
  stage=copy
  [ ! -e $A.new ] || mv $A.new $A.new.failed_$ts || die "cannot move an old $A.new aside"
  mkdir -m 755 $A.new $A.new/reference_v3 || die "rv4_7b directories"
  (cd $I/package && for f in $(awk '{print $2}' SHA256SUMS | tr -d '*') SHA256SUMS; do
     install -m 644 "$f" "$A.new/$f" || exit 1; done) || die "rv4_7b copy (partial copy left in $A.new)"
  [ "$(sha256sum $A.new/SHA256SUMS | cut -c1-64)" = "$NEW_MAN" ] && (cd $A.new && sha256sum -c --quiet SHA256SUMS) \
    && [ "$(wc -l < $A.new/SHA256SUMS)" = "18" ] || die "rv4_7b pins (copy left in $A.new)"
  mv $A.new $A || die "rv4_7b rename"
fi
# --- production files (each backed up and recorded before it is changed)
stage=prod
old_sess=$(sudo bash -c "ls -1dt $RAW2/session_* 2>/dev/null | head -1")
change watch; sudo install -m 644 -o root -g root $I/production/rv4prod_watch.py $W || die "watchdog"
change sync; install -m "$(stat -c %a $G)" $I/production/sync_rv4raw.sh $G.new && mv $G.new $G || die "sync script"
change pmbref; sudo install -m 644 -o root -g root $I/production/pmb_ref.py $P || die "pmb_ref.py"
change pmbhourly; install -m 755 $I/production/pmb_ref_hourly.sh $Q/pmb_ref_hourly.sh || die "pmb_ref_hourly.sh"
change unit; sudo install -m 644 -o root -g root $I/production/$AUX /etc/systemd/system/$AUX \
  && sudo systemctl daemon-reload || die "aux unit"
# --- restart aux on the stage 2 unit
stage=start
sudo systemctl restart $AUX || die "aux restart"
sleep 30
systemctl show $AUX -p ActiveState -p SubState -p NRestarts -p ExecMainStartTimestamp > $L/aux_after_start.txt
grep -qx "ActiveState=active" $L/aux_after_start.txt || die "aux not active 30 s after the restart"
sess=$(sudo bash -c "ls -1dt $RAW2/session_* 2>/dev/null | head -1")
[ -n "$sess" ] && [ "$sess" != "$old_sess" ] || die "no new aux session directory"
sudo python3 -I - "$sess" "$A" > $L/aux_session_check.json <<'PY' || die "aux session is not the stage 2 build with a live backup"
import glob, json, os, sys
m = json.load(open(sys.argv[1] + "/session_manifest.json"))
pins = {l.split()[1].lstrip("*"): l.split()[0] for l in open(sys.argv[2] + "/SHA256SUMS")}
src = m.get("sources_sha256") or {}
aux = m.get("aux") or {}
parts = glob.glob(sys.argv[1] + "/pmb_*.jsonl.part") + glob.glob(sys.argv[1] + "/pmb_*.jsonl.gz")
out = {"session": sys.argv[1].rsplit("/", 1)[-1], "sources_match": {n: src.get(n) == pins.get(n) for n in src},
       "aux_source_matches": aux.get("source_sha256") == pins.get("rv4_aux.py"), "stage": aux.get("stage"),
       "components": aux.get("components"), "pmb_bytes": sum(os.path.getsize(p) for p in parts)}
print(json.dumps(out))
c = out["components"] or {}
ok = out["sources_match"] and all(out["sources_match"].values()) and out["aux_source_matches"] and out["stage"] == 2 \
     and c.get("binance_trades") is True and c.get("pm_backup") is True and not c.get("pm") and out["pmb_bytes"] > 0
sys.exit(0 if ok else 1)
PY
# --- hourly compaction dry run (cron, ubuntu); never twice
change crontab                                  # the new table is built from the verified backup, never a live read
(grep -vxF "$CRON" $L/crontab.before; [ $? -le 1 ] || exit 1; echo "$CRON") > $L/crontab.new || die "cron candidate"
cmp -s <(grep -vxF "$CRON" $L/crontab.before) <(grep -vxF "$CRON" $L/crontab.new) \
  && [ "$(grep -cxF "$CRON" $L/crontab.new)" = 1 ] || die "cron candidate does not keep every existing line"
crontab $L/crontab.new || die "cron install"
crontab -l | cmp -s - $L/crontab.new || die "installed crontab differs from the candidate"
[ "$(systemctl show $U -p InvocationID --value)" = "$main_inv" ] || die "the main recorder's invocation changed (INCIDENT)"
date -u +%FT%TZ > $L/done
echo "aux stage 2 running: session $(basename $sess); main recorder untouched; records in $L"
