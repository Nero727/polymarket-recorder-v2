#!/bin/bash
# One supervised restore test of the raw archive from Drive (DESIGN_RESTORE.md revision 1; QMS #127r1), by hand:
#   nohup setsid /home/ubuntu/rv4_quality/restore_test.sh SCOPE >> /home/ubuntu/rv4_quality/restore.log 2>&1 &
# SCOPE = session:<ns>/<session id> | day:<YYYYMMDD> | chunk:<ns>/<session dir>/<pmb gz>.  One restore at a time (lock).
# The supervisor (outside the cap) starts the capped worker and publishes one result,
# restore/restore_<scope>_<invocation>.json, which is then copied to Drive "Recorder v4 quality/restore".
set -u -o pipefail
Q=/home/ubuntu/rv4_quality; R=$Q/restore; P=/usr/local/lib/rv4prod/restore_test.py
echo "[$(date -u +'%F %T UTC')] restore test ${1:-?} START"
[ $# = 1 ] || { echo "  usage: restore_test.sh SCOPE"; exit 1; }
mkdir -p $R || exit 1
exec 9> $R/.lock || exit 1
flock -n 9 || { echo "  another restore test is running; nothing done"; exit 1; }
/usr/bin/python3 -I $P supervise "$1" $R > $R/.supervise.out 2>&1
rc=$?
echo "  exit $rc: $(head -c 1500 $R/.supervise.out)"
this=$(tail -n 1 $R/.supervise.out)
case "$this" in $R/restore_*.json)
  rclone copy "$this" "drive:Recorder v4 quality/restore" --immutable -q && echo "  result uploaded: $(basename "$this")" \
    || echo "  result upload failed (kept in $R)";;
  *) echo "  no result file from the supervisor";; esac
echo "[$(date -u +'%F %T UTC')] restore test END"
exit $rc
