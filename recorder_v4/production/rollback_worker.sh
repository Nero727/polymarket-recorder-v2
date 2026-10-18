#!/bin/bash
# Rollback of install_worker.sh (QMS #138 trial condition): no new worker admissions, quiesce, then restore.
#   1. $Q/.worker_off stops new batches and new work items (segments_hourly.sh checks it before the lock and before
#      every item; a running unit finishes under its enforced limits).
#   2. The heavy lock is taken (wait up to 3 h): units run only under it, so no validation runs once it is ours.
#   3. A successful scope query must show no rv4-g10-* / rv4-seg-* / rv4-sweep-* scope; otherwise STOP (the flag
#      stays, nothing is restored).
#   4. The files saved by install_worker.sh (segments_unit.py, segments_hourly.sh, restore_test.sh) and the saved
#      crontab are restored and compared; the flag is removed (the old runner does not read it).
# Run as: bash /home/ubuntu/rv4_quality/rollback_worker.sh
set -u -o pipefail
Q=/home/ubuntu/rv4_quality; L=/home/ubuntu/rv4prod_records/install_worker
FILES="segments_unit.py segments_hourly.sh restore_test.sh"
stop() { echo "STOP: $*" >&2; exit 1; }
[ -e $L/done ] && [ ! -e $L/rolled_back ] || stop "no completed install_worker run to roll back in $L"
for f in $FILES crontab; do [ -s $L/$f.before ] || stop "the saved $f is missing in $L"; done
touch $Q/.worker_off || stop "cannot write $Q/.worker_off"
echo "$(date -u +%FT%TZ) worker switched off; waiting for the heavy lock"
exec 9> $Q/.heavy.lock && flock -w 10800 9 || stop "the heavy lock was not free within 3 h (.worker_off stays)"
live=$(systemctl list-units --type=scope --state=active,activating,deactivating --no-legend --plain 'rv4-g10-*' 'rv4-seg-*' \
        'rv4-sweep-*') || stop "the scope query failed (.worker_off stays, nothing restored)"
[ -z "$live" ] || stop "a validation stage scope still runs (.worker_off stays, nothing restored): $live"
for f in $FILES; do
  cp -p $L/$f.before $Q/$f.rollback && mv -f $Q/$f.rollback $Q/$f && cmp -s $L/$f.before $Q/$f || stop "restoring $f"
done
crontab $L/crontab.before && crontab -l | cmp -s - $L/crontab.before || stop "restoring the crontab"
rm -f $Q/.worker_off
date -u +%FT%TZ > $L/rolled_back
echo "rolled back to the saved runner, restore_test.sh and crontab; records in $L"
