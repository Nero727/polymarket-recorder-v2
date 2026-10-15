#!/bin/bash
# Hourly timing diagnostics on the recorder box (DESIGN_TIMING.md section A; operator 2026-10-15: "launch it on the
# V4").  Read-only on the raw tree.  Runs timing.py on the previous complete UTC hour of the current recorder session
# at the lowest CPU/IO priority inside a scope capped at 300 MB memory and half a core, so it cannot starve the
# recorder; writes one JSON per hour and copies new results to Drive ("Recorder v4 quality/timing").
# cron (ubuntu): 7 * * * * /home/ubuntu/rv4_quality/timing_hourly.sh >> /home/ubuntu/rv4_quality/timing_hourly.log 2>&1
set -u -o pipefail
Q=/home/ubuntu/rv4_quality; RAW=/srv/rv4prod/raw/dev; OUT=$Q/timing
exec 9>$Q/.timing.lock; flock -n 9 || { echo "$(date -u +%FT%TZ) previous run still active; skipped"; exit 0; }
hour=$(date -u -d '1 hour ago' +%Y%m%d%H)
sess=$(ls -1dt $RAW/session_* 2>/dev/null | head -1)
[ -n "$sess" ] || { echo "$(date -u +%FT%TZ) no session"; exit 1; }
sid=$(basename "$sess"); mkdir -p "$OUT/$sid"
dest="$OUT/$sid/timing_$hour.json"
[ -e "$dest" ] && { echo "$(date -u +%FT%TZ) $hour already done"; exit 0; }
sudo -n systemd-run --quiet --scope -p MemoryMax=300M -p CPUQuota=50% \
  sudo -n -u ubuntu nice -n 19 ionice -c3 /usr/bin/python3 -I $Q/timing.py "$sess" "$hour" "$dest"
# (sudo -u loads ubuntu's groups, incl. rv4capture, which grants read access to the raw tree; --uid would not)
rc=$?
echo "$(date -u +%FT%TZ) $sid $hour exit $rc"
rclone copy "$OUT" "drive:Recorder v4 quality/timing" --immutable --include "*.json" --stats-one-line -q \
  || echo "$(date -u +%FT%TZ) upload failed (kept locally; next run retries)"
exit $rc
