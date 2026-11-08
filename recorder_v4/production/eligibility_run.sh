#!/bin/bash
# Research labels: book_m (part 1, QMS #142) and trades_tape_main (part 2, QMS #143r1) (DESIGN_RESEARCH_READY.md
# E1).  Every 10 min, eligibility.py runs in a capped scope (200 MB, no swap, half a core, RuntimeMaxSec 900 s,
# nice 19; #188 P3: the 03:00 run took 285-300 s and hit the old 300 s on 2026-11-06 and 11-08).  It reads evidence files only (validation results and segments files, coverage, the dev day seals, the raw
# directory listing, the chain-check reports and day labels) and, when it builds a label, the Drive seal listing.  It
# publishes labels/eligibility_<H>_v<k>.json for every hour past its deadline (at most 12 per run, deadline-first).
# New labels go to Drive "Recorder v4 quality/labels" (upload bounded to 300 s).  No heavy lock: it reads no raw chunk.
# Then rv4_summary.py (QMS #147 f) writes labels/summary_<D>.json for every day whose 24 hours have labels (at most 2
# per run, in its own capped scope), uploaded with the labels.  Silent in the nightly maintenance window.
# #188 R3: both scopes are named (rv4-elig-<ns>, rv4-summ-<ns>).  A scope that did not end in success has its outcome
# appended and fsynced to health/scope_outcomes.jsonl first (#188r1 R3); only then is its own failed state cleared
# (systemctl reset-failed <that scope>).  If the record cannot be written or synced, the scope stays failed.
# cron (ubuntu): */10 * * * * /home/ubuntu/rv4_quality/eligibility_run.sh >> /home/ubuntu/rv4_quality/eligibility_run.log 2>&1
set -u -o pipefail
Q=/home/ubuntu/rv4_quality; OUT=$Q/labels
case $(date -u +%H) in 00|01|02) exit 0;; esac
exec 9>$Q/.eligibility.lock; flock -n 9 || { echo "$(date -u +%FT%TZ) previous run still active; skipped"; exit 0; }
mkdir -p "$OUT"
OUTCOMES=$Q/health/scope_outcomes.jsonl
own() {                 # $1 job, $2 scope, $3 exit (#188r1 R3): a failed scope is reset only after its outcome record
  local res             # (exact scope, time, exit, Result) was appended AND fsynced; on any error it stays failed
  res=$(systemctl show -p Result --value $2.scope 2>/dev/null) || return 0
  case $res in success|"") return 0;; esac
  if printf '{"t": %s, "job": "%s", "scope": "%s.scope", "exit": %s, "result": "%s"}\n' "$(date +%s.%N)" "$1" "$2" \
       "$3" "$res" >> $OUTCOMES && sync $OUTCOMES; then
    echo "$(date -u +%FT%TZ) $1 scope $2.scope result $res (exit $3): recorded; reset-failed"
    sudo -n systemctl reset-failed $2.scope 2>/dev/null
  else
    echo "$(date -u +%FT%TZ) $1 scope $2.scope result $res (exit $3): outcome NOT recorded; left failed"
  fi
}
E=rv4-elig-$(date +%s%N)
sudo -n systemd-run --quiet --scope --unit $E -p MemoryMax=200M -p MemorySwapMax=0 -p CPUQuota=50% -p RuntimeMaxSec=900 \
  sudo -n -u ubuntu nice -n 19 /usr/bin/python3 -I $Q/eligibility.py "$OUT" --seg $Q/segments --cov $Q/coverage \
  --raw /srv/rv4prod/raw/dev --seals /var/lib/rv4_seal/dev --chain $Q/pm_chain > "$OUT/.run.out" 2>&1
rc=$?
[ ! -s "$OUT/.run.out" ] || { cat "$OUT/.run.out"; echo "$(date -u +%FT%TZ) eligibility exit $rc"; }
own eligibility $E $rc
S=rv4-summ-$(date +%s%N)
sudo -n systemd-run --quiet --scope --unit $S -p MemoryMax=200M -p MemorySwapMax=0 -p CPUQuota=50% -p RuntimeMaxSec=900 \
  sudo -n -u ubuntu nice -n 19 /usr/bin/python3 -I $Q/rv4_summary.py "$OUT" --seg $Q/segments --cov $Q/coverage \
  --raw /srv/rv4prod/raw/dev --seals /var/lib/rv4_seal/dev --chain $Q/pm_chain > "$OUT/.summary.out" 2>&1
rc=$?
[ ! -s "$OUT/.summary.out" ] || { cat "$OUT/.summary.out"; echo "$(date -u +%FT%TZ) summary exit $rc"; }
own summary $S $rc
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
