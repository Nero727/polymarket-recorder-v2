#!/bin/bash
# Hourly Binance trade continuity and backfill (rev 7 stage 1; QMS #117r1 S1-R4a, #118 R5) plus timing for the second
# process.  Read-only on the raw tree.  bin_continuity.py evaluates, in order, every hour after the last one done up to
# two hours ago (an hour needs the first chunk of the next hour), over the namespaces `second` and `dev`: expected ids
# from Binance REST, missing ids per namespace, delays, REST aggregates for ids no capture holds; unresolved gaps stay
# open and are retried every run.  Then timing.py on the second process's latest session for the previous hour.
# Low priority in a scope capped at 250 MB and half a core; results copied to Drive "Recorder v4 quality".
# cron (ubuntu): 9 * * * * /home/ubuntu/rv4_quality/continuity_hourly.sh >> /home/ubuntu/rv4_quality/continuity_hourly.log 2>&1
set -u -o pipefail
Q=/home/ubuntu/rv4_quality; RAW=/srv/rv4prod/raw; OUT=$Q/continuity
exec 9>$Q/.continuity.lock; flock -n 9 || { echo "$(date -u +%FT%TZ) previous run still active; skipped"; exit 0; }
hour=$(date -u -d '1 hour ago' +%Y%m%d%H); until=$(date -u -d '2 hours ago' +%Y%m%d%H)
mkdir -p "$OUT"
scope() { sudo -n systemd-run --quiet --scope -p MemoryMax=250M -p CPUQuota=50% sudo -n -u ubuntu nice -n 19 ionice -c3 "$@"; }
scope /usr/bin/python3 -I $Q/bin_continuity.py "$RAW" "$OUT" --until "$until"
rc=$?
echo "$(date -u +%FT%TZ) continuity until $until exit $rc"
sess=$(ls -1dt $RAW/second/session_* 2>/dev/null | head -1)
if [ -n "$sess" ]; then
  sid=$(basename "$sess"); mkdir -p "$Q/timing_second/$sid"
  dest="$Q/timing_second/$sid/timing_$hour.json"
  if [ ! -e "$dest" ]; then
    scope /usr/bin/python3 -I $Q/timing.py "$sess" "$hour" "$dest"
    echo "$(date -u +%FT%TZ) timing second $sid $hour exit $?"
  fi
fi
rclone copy "$OUT" "drive:Recorder v4 quality/bin_continuity" --immutable --exclude state.json -q \
  || echo "$(date -u +%FT%TZ) continuity upload failed (kept locally; next run retries)"
rclone copy "$Q/timing_second" "drive:Recorder v4 quality/timing_second" --immutable --include "*.json" -q \
  || echo "$(date -u +%FT%TZ) timing upload failed (kept locally; next run retries)"
exit $rc
