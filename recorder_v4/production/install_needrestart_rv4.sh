#!/bin/bash
# Installs the needrestart drop-in (QMS #167) as /etc/needrestart/conf.d/rv4_recorders.conf, so that automatic
# restarts after library updates skip recorder_v4 and recorder_v4_aux.  Nothing is restarted; no recorder is touched.
#   - the drop-in and the check script must be the reviewed files (pinned); the target must not exist;
#   - before: the check must show both recorders at "default" (restarted automatically) and the config parsing;
#   - after: the target is the pinned file, the check shows "recorder_v4.service 0 1", "recorder_v4_aux.service 0 1"
#     and "cron.service default 0", and `needrestart -r l -b` runs (exit 0, its version line);
#   - otherwise the target is removed again and the removal verified (removed.ok), or RESTORE INCOMPLETE.
# Records: /home/ubuntu/rv4prod_records/install_needrestart_rv4 (created once; an existing one stops the run).
# The workstation first copies the three files into /home/ubuntu/rv4_nr_incoming/.  Run as ubuntu:
#   bash /home/ubuntu/rv4_nr_incoming/install_needrestart_rv4.sh
set -u -o pipefail
I=/home/ubuntu/rv4_nr_incoming; T=/etc/needrestart/conf.d/rv4_recorders.conf
R=/home/ubuntu/rv4prod_records/install_needrestart_rv4
pin() { case $1 in
  needrestart_rv4.conf) echo a3a4f3d20946167d1a8f693be02497fe494a5a75441c65d282543fa21090a655;;
  check_needrestart_rv4.sh) echo 12cb444a419d7ab045fd16a7805478a9ce02c588ca3ea7f68a92a633ab3a7d82;;
  esac; }
mkdir -m 700 $R || { echo "STOP: $R exists or cannot be created; nothing changed"; exit 1; }
stop() { echo "STOP: $*" | tee -a $R/stopped.txt; echo "nothing changed"; exit 1; }
for f in needrestart_rv4.conf check_needrestart_rv4.sh; do
  [ "$(sha256sum $I/$f | cut -c1-64)" = "$(pin $f)" ] || stop "$f is not the reviewed file"
done
[ ! -e $T ] || stop "$T already exists"
bash $I/check_needrestart_rv4.sh > $R/before.txt 2>&1 || stop "the current configuration does not check: $(tail -1 $R/before.txt)"
grep -qx "recorder_v4.service default 0" $R/before.txt && grep -qx "recorder_v4_aux.service default 0" $R/before.txt \
  || stop "the recorders are not at the default before the install: $(tr '\n' ' ' < $R/before.txt)"
undo() {
  echo "FAILED: $*" | tee -a $R/stopped.txt
  sudo -n rm -f $T
  if [ ! -e $T ] && bash $I/check_needrestart_rv4.sh > $R/after_removal.txt 2>&1 && cmp -s $R/before.txt $R/after_removal.txt; then
    date -u +%FT%TZ > $R/removed.ok; echo "removed again; the configuration is as before"
  else
    echo "RESTORE INCOMPLETE: see $R"
  fi
  exit 1
}
sudo -n install -m 644 -o root -g root $I/needrestart_rv4.conf $T || undo "installing $T"
[ "$(sudo -n sha256sum $T | cut -c1-64)" = "$(pin needrestart_rv4.conf)" ] || undo "$T is not the pinned file"
bash $I/check_needrestart_rv4.sh > $R/after.txt 2>&1 || undo "the configuration does not check: $(tail -1 $R/after.txt)"
printf 'recorder_v4.service 0 1\nrecorder_v4_aux.service 0 1\ncron.service default 0\n' | cmp -s - $R/after.txt \
  || undo "unexpected decisions: $(tr '\n' ' ' < $R/after.txt)"
sudo -n needrestart -r l -b > $R/needrestart_list.txt 2>&1 && grep -q "^NEEDRESTART-VER:" $R/needrestart_list.txt \
  || undo "needrestart -r l -b failed: $(tail -1 $R/needrestart_list.txt)"
date -u +%FT%TZ > $R/done
echo "installed $T: automatic restarts skip recorder_v4 and recorder_v4_aux; records in $R"
