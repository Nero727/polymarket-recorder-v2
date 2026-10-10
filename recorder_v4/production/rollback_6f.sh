#!/bin/bash
# Roll recorder v4 back from revision 6f to 6e (QMS #109 E5), only by explicit operator/engineer decision.
# Stops recorder_v4 (the watchdog stays), requires quiescence, restores the five 6e files from /home/ubuntu/rv4_6e_rollback,
# verifies all 16 6e pins and starts once.  Keeps every capture and the current persistent ledgers/registry; never
# falls back to recorder_v2.  Run as: ssh PolyBot 'bash -s' < rollback_6f.sh
set -u -o pipefail
R=/home/ubuntu/rv4; B=/home/ubuntu/rv4_6e_rollback; U=recorder_v4.service
OLD_MAN=8eeb80b05e42ab8c3a6cf7b3fefd83d5af8843e0c62d8a9f885ed8b1e8805e1b
FILES="book_poller.py raw_capture.py test_recorder_v4.py SPEC_V4.md SHA256SUMS"
die() { echo "STOP: $*" >&2; exit 1; }
[ "$(sha256sum $B/SHA256SUMS | cut -c1-64)" = "$OLD_MAN" ] || die "rollback copies are not 6e"
sudo systemctl stop $U || die "stop failed"
[ "$(systemctl is-active $U)" != active ] || die "recorder_v4 still active"
procs=/sys/fs/cgroup/system.slice/$U/cgroup.procs
[ ! -e $procs ] || [ -z "$(cat $procs)" ] || die "processes remain in the unit"
for f in $FILES; do install -m 644 $B/$f $R/.$f.6e-back && mv -f $R/.$f.6e-back $R/$f || die "restore $f"; done
(cd $R && sha256sum -c --quiet SHA256SUMS) && [ "$(sha256sum $R/SHA256SUMS | cut -c1-64)" = "$OLD_MAN" ] \
  || die "restored 6e pins do not verify (recorder stopped)"
sudo systemctl start $U || die "start failed (recorder stopped)"
sleep 20
echo "recorder_v4: $(systemctl is-active $U), restarts $(systemctl show -p NRestarts --value $U); 6e restored"
