#!/bin/bash
# Roll the MAIN recorder back from rev 7 to 6f (QMS #117r1 S1-R4: restores main's Binance trade capture), only by
# explicit decision.  Stops recorder_v4 (the watchdog and the aux process stay), restores the 6f files, the 6f manifest
# and the 6f unit (without --no-binance-trades) from /home/ubuntu/rv4_6f_rollback7, removes the rev 7-only files from
# the main install, verifies all 6f pins, starts once and checks that the new session captures trades again.
# Run as: ssh PolyBot 'bash -s' < rollback_7.sh
set -u -o pipefail
echo "STOP: stage 1b (the handoff) is not reviewed yet (QMS #118 R3, R4, R7, R8, R9); this script is inert" >&2
exit 1
R=/home/ubuntu/rv4; B=/home/ubuntu/rv4_6f_rollback7; U=recorder_v4.service; RAW=/srv/rv4prod/raw/dev
OLD_MAN=09b5e4378097f11acc9ba2dcc38dc6f8b642e1fc8160967501eb50579a0fa94a
FILES="make_v4.py recorder_v4_proposed.py test_recorder_v4.py rv4_aux.py test_rv4_aux.py"
die() { echo "STOP: $*" >&2; exit 1; }
[ "$(sha256sum $B/SHA256SUMS | cut -c1-64)" = "$OLD_MAN" ] || die "rollback copies are not 6f"
[ -f $B/$U ] && ! grep -q -- "--no-binance-trades" $B/$U || die "rollback unit missing or without trades"
sess_old=$(sudo bash -c "ls -1dt $RAW/session_* | head -1")
sudo systemctl stop $U || die "stop failed"
[ "$(systemctl is-active $U)" != active ] || die "recorder_v4 still active"
procs=/sys/fs/cgroup/system.slice/$U/cgroup.procs
[ ! -e $procs ] || [ -z "$(cat $procs)" ] || die "processes remain in the unit"
for f in $FILES SHA256SUMS; do
  if [ -e $B/$f ]; then install -m 644 $B/$f $R/.$f.6f-back && mv -f $R/.$f.6f-back $R/$f || die "restore $f"
  else rm -f -- $R/$f || die "remove rev 7-only $f"; fi
done
(cd $R && sha256sum -c --quiet SHA256SUMS) && [ "$(sha256sum $R/SHA256SUMS | cut -c1-64)" = "$OLD_MAN" ] \
  || die "restored 6f pins do not verify (recorder stopped)"
sudo install -m 644 -o root -g root $B/$U /etc/systemd/system/$U && sudo systemctl daemon-reload || die "unit restore (recorder stopped)"
sudo systemctl start $U || die "start failed (recorder stopped)"
sleep 20
[ "$(systemctl is-active $U)" = active ] || die "not active 20 s after start"
sess_new=$(sudo bash -c "ls -1dt $RAW/session_* | head -1")
[ "$sess_new" != "$sess_old" ] || die "no new session directory"
sudo python3 -I -c "import json, sys; m = json.load(open(sys.argv[1] + '/session_manifest.json')); \
sys.exit(0 if (m.get('args') or {}).get('binance_trades') is True else 1)" "$sess_new" || die "the restored session does not capture trades"
echo "recorder_v4: active, 6f restored with Binance trades; new session $(basename $sess_new)"
