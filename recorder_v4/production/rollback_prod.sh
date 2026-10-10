#!/bin/bash
# recorder_v4 production rollback: stop and disable v4 and its watch timer, restore the previous sync script.
# Keeps every recorded file (/srv/rv4prod, /var/lib/polybot_recorder/raw_v4, /var/lib/rv4prod_health) and the
# records directory.  recorder_v2 stays stopped (operator decision); starting it is a separate operator choice.
# Run as: ssh PolyBot 'bash -s' < rollback_prod.sh
set -u -o pipefail
L=/home/ubuntu/rv4prod_records
die() { echo "STOP: $*" >&2; exit 1; }
sudo systemctl disable --now recorder_v4.service || die "recorder_v4 disable/stop failed; watchdog left active"
[ "$(systemctl is-enabled recorder_v4.service)" = "disabled" ] \
  || die "recorder_v4 remains enabled or enablement is unknown; watchdog left active"
st=$(systemctl is-active recorder_v4.service); echo "recorder_v4: $st"
case "$st" in inactive|failed) ;; *) die "recorder_v4 did not stop; the watch timer and its disk guard stay active";; esac
sudo systemctl disable --now rv4prod-watch.timer || die "watch timer"
echo "watch timer: $(systemctl is-active rv4prod-watch.timer)"
if [ -f $L/sync_task7.sh.before ]; then
  install -m "$(stat -c %a $L/sync_task7.sh.before)" $L/sync_task7.sh.before /home/ubuntu/.config/gdrive/sync_task7.sh.new \
    && mv /home/ubuntu/.config/gdrive/sync_task7.sh.new /home/ubuntu/.config/gdrive/sync_task7.sh && echo "sync restored" \
    || die "sync restore"
fi
date -u +%s > $L/rollback_epoch
