#!/bin/bash
# Research labels: book_m (part 1, QMS #142) and trades_tape_main (part 2, QMS #143r1) (DESIGN_RESEARCH_READY.md
# E1).  Every 10 min, eligibility.py runs in a capped scope (200 MB, no swap, half a core, RuntimeMaxSec 300 s,
# nice 19).  It reads evidence files only (validation results and segments files, coverage, the dev day seals, the raw
# directory listing, the chain-check reports and day labels) and, when it builds a label, the Drive seal listing.  It
# publishes labels/eligibility_<H>_v<k>.json for every hour past its deadline (at most 12 per run, deadline-first).
# New labels go to Drive "Recorder v4 quality/labels" (upload bounded to 300 s).  No heavy lock: it reads no raw chunk.
# Then rv4_summary.py (QMS #147 f) writes labels/summary_<D>.json for every day whose 24 hours have labels (at most 2
# per run, in its own capped scope), uploaded with the labels.  Silent in the nightly maintenance window.
# cron (ubuntu): */10 * * * * /home/ubuntu/rv4_quality/eligibility_run.sh >> /home/ubuntu/rv4_quality/eligibility_run.log 2>&1
set -u -o pipefail
Q=/home/ubuntu/rv4_quality; OUT=$Q/labels
case $(date -u +%H) in 00|01|02) exit 0;; esac
exec 9>$Q/.eligibility.lock; flock -n 9 || { echo "$(date -u +%FT%TZ) previous run still active; skipped"; exit 0; }
mkdir -p "$OUT"
sudo -n systemd-run --quiet --scope -p MemoryMax=200M -p MemorySwapMax=0 -p CPUQuota=50% -p RuntimeMaxSec=300 \
  sudo -n -u ubuntu nice -n 19 /usr/bin/python3 -I $Q/eligibility.py "$OUT" --seg $Q/segments --cov $Q/coverage \
  --raw /srv/rv4prod/raw/dev --seals /var/lib/rv4_seal/dev --chain $Q/pm_chain > "$OUT/.run.out" 2>&1
rc=$?
[ ! -s "$OUT/.run.out" ] || { cat "$OUT/.run.out"; echo "$(date -u +%FT%TZ) eligibility exit $rc"; }
sudo -n systemd-run --quiet --scope -p MemoryMax=200M -p MemorySwapMax=0 -p CPUQuota=50% -p RuntimeMaxSec=300 \
  sudo -n -u ubuntu nice -n 19 /usr/bin/python3 -I $Q/rv4_summary.py "$OUT" --seg $Q/segments --cov $Q/coverage \
  --raw /srv/rv4prod/raw/dev --seals /var/lib/rv4_seal/dev --chain $Q/pm_chain > "$OUT/.summary.out" 2>&1
rc=$?
[ ! -s "$OUT/.summary.out" ] || { cat "$OUT/.summary.out"; echo "$(date -u +%FT%TZ) summary exit $rc"; }
if grep -q ": v[0-9]" "$OUT/.run.out" || grep -q ": written" "$OUT/.summary.out" || [ -e "$OUT/.upload_failed" ]; then
  if timeout 300 rclone copy "$OUT" "drive:Recorder v4 quality/labels" --immutable --include "eligibility_*.json" \
      --include "eligibility_*.json.gz" \
      --include "summary_*.json" -q; then
    rm -f "$OUT/.upload_failed"
  else
    touch "$OUT/.upload_failed"; echo "$(date -u +%FT%TZ) labels upload failed (kept locally; the next run retries)"
  fi
fi
exit 0
