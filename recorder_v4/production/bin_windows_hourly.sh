#!/bin/bash
# Hourly per-window Binance trade-id evidence (bin_windows.py; DESIGN_RESEARCH_READY.md H4; QMS #153, #153 R2): for
# every segments result of the main namespace without a bin_windows record, oldest hour first, runs bin_windows.py in
# a scope capped at 300 MB and half a core at the lowest priority (as coverage_hourly.sh).  Read-only on the raw tree
# and the segments results.  Per hour, by bin_windows.py's exit:
#   0  the evidence file bin_windows_<sid>_<H>.json was written (or exists);
#   3  not ready (an open part of H or H+1): retried next run; cheap, so it does not count toward MAX;
#   4  no raw spot input for H on the box: an explicit disposition bin_windows_<sid>_<H>.absent.json (status unknown,
#      reason) is written once and the hour is not retried;
#   1, 5 (an error, or a file vanished while read): the attempt is counted in .state/<sid>_<H>.attempts and retried
#      next run; after ATTEMPTS failed attempts a disposition bin_windows_<sid>_<H>.failed.json (status unknown, the
#      exits) is written once and the hour is not retried.
# MAX bounds the runs that did real work (exits 0, 1, 5), so hours with a disposition never block newer hours.  A
# disposition is not an eligibility decision: it records unknown; an evidence file made later (e.g. from a restore
# of the Drive copy) takes precedence for the reader.  Every record is written once, so the Drive upload is --immutable.
# cron (ubuntu): 32 * * * * /home/ubuntu/rv4_quality/bin_windows_hourly.sh >> /home/ubuntu/rv4_quality/bin_windows_hourly.log 2>&1
set -u -o pipefail
Q=/home/ubuntu/rv4_quality; OUT=$Q/bin_windows; RAW=/srv/rv4prod/raw/dev; MAX=${MAX:-40}; ATTEMPTS=3
exec 9> $Q/.bin_windows.lock; flock -n 9 || { echo "$(date -u +%FT%TZ) previous run still active; skipped"; exit 0; }
mkdir -p $OUT/.state
now() { date -u +%FT%TZ; }
disposition() {                         # $1 sid_h, $2 kind (absent|failed), $3 reason: written once, atomically
  local f=$OUT/bin_windows_$1.$2.json sid=${1%_*} h=${1##*_}
  [ -e $f ] && return 0
  printf '{"tool": "bin_windows_hourly.sh", "session": "%s", "hour": "%s", "status": "unknown", "disposition": "%s", "reason": "%s", "at_utc": "%s"}\n' \
    "$sid" "$h" "$2" "$3" "$(now)" > $f.tmp && mv $f.tmp $f
}
n=0
for r in $(ls $Q/segments/session_*/segments_*_??????????.json 2>/dev/null | awk -F_ '{print $NF, $0}' | sort | cut -d' ' -f2); do
  b=$(basename $r .json); sid_h=${b#segments_}
  [ -e $OUT/bin_windows_$sid_h.json ] || [ -e $OUT/bin_windows_$sid_h.absent.json ] \
    || [ -e $OUT/bin_windows_$sid_h.failed.json ] && continue
  [ $n -ge $MAX ] && break
  sudo -n systemd-run --quiet --scope -p MemoryMax=300M -p MemorySwapMax=0 -p CPUQuota=50% -p RuntimeMaxSec=1200 \
    sudo -n -u ubuntu nice -n 19 ionice -c3 /usr/bin/python3 -I $Q/bin_windows.py $RAW $r $OUT
  rc=$?
  echo "$(now) $sid_h exit $rc"
  case $rc in
    0) n=$((n + 1));;
    3) ;;
    4) disposition $sid_h absent "no raw spot input for the hour on the box";;
    *) n=$((n + 1)); a=$(( $(cat $OUT/.state/$sid_h.attempts 2>/dev/null || echo 0) + 1 ))
       echo $a > $OUT/.state/$sid_h.attempts
       [ $a -ge $ATTEMPTS ] && disposition $sid_h failed "$a failed attempts, the last with exit $rc";;
  esac
done
rclone copy $OUT "drive:Recorder v4 quality/bin_windows" --immutable --include "bin_windows_*.json" -q \
  || echo "$(now) bin_windows upload failed (kept locally; next run retries)"
exit 0
