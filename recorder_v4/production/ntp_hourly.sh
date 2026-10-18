#!/bin/bash
# Hourly independent-reference clock consistency measurement (DESIGN_RESEARCH_READY.md F2; QMS #139r2): REPORT ONLY,
# never used for admission.  ntp_check.py runs in a capped scope (50 MB, no swap, a quarter core, RuntimeMaxSec 60 s),
# sends 12 SNTP packets (UDP 123 outbound) and writes ntp/ntp_<YYYYMMDDHH>.json once; results go to Drive
# "Recorder v4 quality/ntp" (upload bounded to 120 s).  No heavy lock: it reads no raw data.
# cron (ubuntu): 3 * * * * /home/ubuntu/rv4_quality/ntp_hourly.sh >> /home/ubuntu/rv4_quality/ntp_hourly.log 2>&1
set -u -o pipefail
Q=/home/ubuntu/rv4_quality; OUT=$Q/ntp
exec 9>$Q/.ntp.lock; flock -n 9 || { echo "$(date -u +%FT%TZ) previous run still active; skipped"; exit 0; }
mkdir -p "$OUT"
H=$(date -u +%Y%m%d%H)
sudo -n systemd-run --quiet --scope -p MemoryMax=50M -p MemorySwapMax=0 -p CPUQuota=25% -p RuntimeMaxSec=60 \
  sudo -n -u ubuntu /usr/bin/python3 -I $Q/ntp_check.py "$OUT"
rc=$?
echo "$(date -u +%FT%TZ) ntp exit $rc"
[ $rc = 0 ] || /usr/bin/python3 -I $Q/ntp_check.py "$OUT" --record-failure $H $rc   # no hour of a run without a record
timeout 120 rclone copy "$OUT" "drive:Recorder v4 quality/ntp" --immutable --include "ntp_*.json" -q \
  || echo "$(date -u +%FT%TZ) ntp upload failed (kept locally; next run retries)"
exit 0
