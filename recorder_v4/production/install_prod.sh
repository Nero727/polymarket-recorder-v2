#!/bin/bash
# recorder_v4 production install (operator decision 2026-10-10: run v4 directly, judge the first 30 minutes and the
# window transitions, observe the first 24 hours; QMS #107/#107r1).  Does NOT start the recorder: start_prod.sh does,
# 180 s before a quarter-hour boundary (ONBOX_ACCEPTANCE_V4.md section 6), after its own checks (E1).  The workstation
# first copies the production files plus their SHA256SUMS into /home/ubuntu/rv4prod_stage.  Every check runs before
# any change; recorder_v4 is enabled only after every other step succeeded (E3).  Prints states and paths only.
# Run as: ssh PolyBot 'bash -s' < install_prod.sh
set -u -o pipefail
umask 077
S=/home/ubuntu/rv4prod_stage; R=/home/ubuntu/rv4; L=/home/ubuntu/rv4prod_records; G=/home/ubuntu/.config/gdrive/sync_task7.sh
die() { echo "STOP: $*" >&2; [ -d $L ] && echo "$*" > $L/install_failed.txt; exit 1; }
# --- preflight: nothing is changed until all of these pass
[ "$(systemctl is-active recorder_v2.service)" = "inactive" ] || die "recorder_v2 is not inactive"
[ "$(systemctl is-active trades_sidecar.service)" = "active" ] || die "trades_sidecar is not active"
units=$(systemctl list-units 'rv4-*' --type=service --state=activating,active,reloading,deactivating --no-legend --plain) \
  || die "cannot list the private units"
[ -z "$units" ] || die "Phase-A units are active"
[ "$(systemctl show -p LoadState --value recorder_v4.service)" = "not-found" ] || die "recorder_v4.service exists"
(cd $S && sha256sum -c --quiet SHA256SUMS) || die "staged files do not match their sums"
(cd $R && sha256sum -c --quiet SHA256SUMS) || die "package pins"
[ "$(sudo stat -c '%U %a' /etc/recorder_v4.env)" = "root 600" ] || die "credential file"
id rv4capture > /dev/null 2>&1 || die "no rv4capture user"
command -v flock > /dev/null || die "flock missing (needed by the sync script)"
free=$(df -B1 --output=avail / | tail -1 | tr -d ' ')
[ "$free" -ge 5000000000 ] || die "less than 5 GB free"
[ ! -e /srv/rv4prod ] && [ ! -e /var/lib/polybot_recorder/raw_v4 ] && [ ! -e $L ] || die "a target path exists"
[ "$(sha256sum $G | cut -c1-64)" = "75d7bf3de65a9c738b5dbb39fbf70624dc5fec5e8ccfc8dfa580e93ef9f88b15" ] \
  || die "sync_task7.sh is not the reviewed version"
# --- install
mkdir -m 700 $L || die "records directory"
cp $S/SHA256SUMS $L/installed_SHA256SUMS || die "records"
sudo install -d -m 700 -o rv4capture -g rv4capture /srv/rv4prod /srv/rv4prod/raw || die "raw directory"
sudo install -d -m 755 -o rv4capture -g rv4capture /var/lib/polybot_recorder/raw_v4 || die "legacy directory"
sudo install -d -m 755 -o root -g root /usr/local/lib/rv4prod || die "watch directory"
sudo install -m 644 -o root -g root $S/rv4prod_watch.py /usr/local/lib/rv4prod/rv4prod_watch.py || die "watch script"
sudo install -m 644 -o root -g root $S/recorder_v4.service $S/rv4prod-watch.service $S/rv4prod-watch.timer \
  /etc/systemd/system/ || die "units"
sudo systemctl daemon-reload || die "daemon-reload"
sudo systemd-analyze verify /etc/systemd/system/recorder_v4.service /etc/systemd/system/rv4prod-watch.service \
  /etc/systemd/system/rv4prod-watch.timer > $L/verify.txt 2>&1; echo $? > $L/verify.exit
[ "$(cat $L/verify.exit)" = "0" ] || die "systemd-analyze verify failed (see $L/verify.txt)"
cp -p $G $L/sync_task7.sh.before || die "sync backup"
install -m "$(stat -c %a $G)" $S/sync_task7.sh $G.new && mv $G.new $G || die "sync update"
sudo systemctl enable --now rv4prod-watch.timer || die "watch timer"
sudo systemctl enable recorder_v4.service || die "enable recorder_v4"
echo ok > $L/install_ok.txt
echo "installed (not started): recorder_v4 enabled, watch timer active, sync updated; verify exit 0"
