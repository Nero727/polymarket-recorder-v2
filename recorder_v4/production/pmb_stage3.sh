#!/bin/bash
# Nightly rev 7 stage 3 (DESIGN_PMB_STAGE3.md; QMS #124): after the 00:35 sync, under the sync's lock:
#  1. Drive md5 listings of "Recorder v4 raw/second" and ".../dev" (ubuntu, rclone);
#  2. the bounded remote rebuild of one reference pair from Drive alone (ubuntu: rclone; scope 250 MB, half a core);
#  3. the prune as the capture user (the files are its), with --delete ONLY when $S/ENABLE_DELETION exists (enabled by
#     hand after the gates in the design pass; until then a dry run that lists what it would delete);
#  4. results and a copy of the ledger to Drive "Recorder v4 quality/pmb_stage3".
# cron (ubuntu): 15 2 * * * /home/ubuntu/rv4_quality/pmb_stage3.sh >> /home/ubuntu/rv4_quality/pmb_stage3.log 2>&1
set -u -o pipefail
Q=/home/ubuntu/rv4_quality; S=$Q/pmb_stage3; RUN=/var/tmp/pmb_stage3_run
LOCK=/home/ubuntu/.config/gdrive/sync_rv4raw.lock; P=/usr/local/lib/rv4prod/pmb_stage3.py
NS=/srv/rv4prod/raw/second; LEDGER=$NS/pmb_stage3_ledger.jsonl; QD="drive:Recorder v4 quality/pmb_stage3"
echo "[$(date -u +'%F %T UTC')] pmb stage 3 START"
exec 9> "$LOCK" || { echo "  cannot open the sync lock; nothing done"; exit 1; }
flock -w 3600 9 || { echo "  the sync still runs after 1 h; nothing done"; exit 0; }
mkdir -p $S/results || exit 1
rm -rf "$RUN" && mkdir -m 755 "$RUN" "$RUN/rebuild" || { echo "  run directory; nothing done"; exit 1; }
rclone md5sum "drive:Recorder v4 raw/second" > "$RUN/second.md5" && rclone md5sum "drive:Recorder v4 raw/dev" > "$RUN/dev.md5" \
  || { echo "  Drive md5 listing failed; nothing deleted"; exit 1; }
chmod 644 "$RUN"/*.md5
scope() { sudo -n systemd-run --quiet --scope -p MemoryMax=250M -p MemorySwapMax=0 -p CPUQuota=50% "$@"; }
scope sudo -n -u ubuntu nice -n 19 ionice -c3 /usr/bin/python3 -I $P remote-rebuild $NS $S/results \
  --drive-md5-second "$RUN/second.md5" --drive-md5-dev "$RUN/dev.md5"
echo "  remote rebuild exit $?"
latest=$(ls -1 $S/results/remote_rebuild_*.json 2>/dev/null | tail -1)
[ -n "$latest" ] && cp "$latest" "$RUN/rebuild/" && chmod 644 "$RUN"/rebuild/*
DEL=""; [ -e $S/ENABLE_DELETION ] && DEL="--delete"
echo "  deletion $([ -n "$DEL" ] && echo ENABLED || echo 'disabled (dry run)')"
scope sudo -n -u rv4capture nice -n 19 ionice -c3 /usr/bin/python3 -I $P prune $NS \
  --drive-md5-second "$RUN/second.md5" --drive-md5-dev "$RUN/dev.md5" --rebuild-dir "$RUN/rebuild" --ledger $LEDGER $DEL
rc=$?
echo "  prune exit $rc"
rclone copy $S/results "$QD/results" --immutable -q || echo "  results upload failed (next run retries)"
[ ! -e $LEDGER ] || rclone copyto $LEDGER "$QD/ledger_$(date -u +%Y%m%d).jsonl" -q || echo "  ledger upload failed"
echo "[$(date -u +'%F %T UTC')] pmb stage 3 END"
exit $rc
