#!/bin/bash
# Hourly Polymarket chain check (recorder v4 part 2; DESIGN_PM_CHAIN.md revision 3; QMS #122r3): one sampled window per
# hour, two independent enumerations of the exchange's OrdersMatched settlements, linked to the main and backup
# last_trade_price notifications; certain misses only.  Read-only on the raw tree; low priority in a scope capped at
# 250 MB and half a core; results copied to Drive "Recorder v4 quality/pm_chain" (never the state or temporary files).
# cron (ubuntu): 40 * * * * /home/ubuntu/rv4_quality/pm_chain_hourly.sh >> /home/ubuntu/rv4_quality/pm_chain_hourly.log 2>&1
set -u -o pipefail
Q=/home/ubuntu/rv4_quality; OUT=$Q/pm_chain
exec 9>$Q/.pm_chain.lock; flock -n 9 || { echo "$(date -u +%FT%TZ) previous run still active; skipped"; exit 0; }
mkdir -p "$OUT"
sudo -n systemd-run --quiet --scope -p MemoryMax=250M -p MemorySwapMax=0 -p CPUQuota=50% \
  sudo -n -u ubuntu nice -n 19 /usr/bin/python3 -I $Q/pm_chain_check.py /srv/rv4prod/raw "$OUT"
rc=$?
echo "$(date -u +%FT%TZ) pm_chain exit $rc"
# coverage labels (QMS #127r1) and F1 reports (QMS #141), each written once when final, for EVERY day since the chain
# check started (catch-up: no day is skipped after an outage; at most 7 writes per run, the next run resumes)
nice -n 19 /usr/bin/python3 -I $Q/pm_chain_coverage.py "$OUT" --catchup 20261015
nice -n 19 /usr/bin/python3 -I $Q/pm_completeness.py "$OUT" --catchup 20261015 $Q/segments
sudo -n systemd-run --quiet --scope -p MemoryMax=250M -p MemorySwapMax=0 -p CPUQuota=50% -p RuntimeMaxSec=1200 \
  sudo -n -u ubuntu nice -n 19 /usr/bin/python3 -I $Q/chain_recovered.py "$OUT" $Q/chain_recovered   # QMS #129 C
rclone copy "$OUT" "drive:Recorder v4 quality/pm_chain" --immutable --include "pm_chain_*" --include "pm_completeness_*" -q \
  || echo "$(date -u +%FT%TZ) pm_chain upload failed (kept locally; next run retries)"
rclone copy $Q/chain_recovered "drive:Recorder v4 quality/chain_recovered" --immutable --include "chain_recovered_*" -q \
  || echo "$(date -u +%FT%TZ) chain_recovered upload failed (kept locally; next run retries)"
exit $rc
