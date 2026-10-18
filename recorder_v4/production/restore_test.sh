#!/bin/bash
# One supervised restore test of the raw archive from Drive (DESIGN_RESTORE.md revision 1; QMS #127r1), by hand:
#   nohup setsid /home/ubuntu/rv4_quality/restore_test.sh SCOPE >> /home/ubuntu/rv4_quality/restore.log 2>&1 &
# SCOPE = session:<ns>/<session id> | day:<YYYYMMDD>[/<ns>] | chunk:<ns>/<session dir>/<pmb gz>.  One heavy job at a
# time: the restore waits (up to 2 h) for the shared lock held by the validation worker, and announces itself in
# $Q/.heavy.want while it waits, so the worker starts no new work item (QMS #137 R2, #138 Q138-1: at most the running
# unit remains -- G10 1800 s + 300 s backstop + ~105 s stop confirmation, 30 s, the wait 600 s, segments 2400 s + 300 s
# + ~105 s, 30 s -- plus the upload, bounded to 300 s: <= ~100 min of the 2 h).
# The supervisor (outside the cap) starts the capped worker and publishes one result,
# restore/restore_<scope>_<invocation>.json, which is then copied to Drive "Recorder v4 quality/restore".
set -u -o pipefail
Q=/home/ubuntu/rv4_quality; R=$Q/restore; P=/usr/local/lib/rv4prod/restore_test.py
echo "[$(date -u +'%F %T UTC')] restore test ${1:-?} START"
[ $# = 1 ] || { echo "  usage: restore_test.sh SCOPE"; exit 1; }
mkdir -p $R || exit 1
exec 9> $Q/.heavy.lock || exit 1               # shared with the hourly validation (QMS #129 R6): one heavy job at a time
echo $$ > $Q/.heavy.want                         # QMS #137 R2: the validation worker yields at its next unit boundary
unwant() { [ "$(cat $Q/.heavy.want 2>/dev/null)" = "$$" ] && rm -f $Q/.heavy.want; return 0; }   # only our own flag
trap unwant EXIT
flock -w 7200 9 || { echo "  another heavy job held the lock for 2 h; nothing done"; exit 1; }
unwant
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
