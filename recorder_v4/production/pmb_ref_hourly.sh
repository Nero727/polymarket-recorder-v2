#!/bin/bash
# Hourly compaction dry run of the aux Polymarket backup stream (rev 7 stage 2; DESIGN_REV7.md revision 3; QMS #120).
# pmb_ref.py writes a verified reference pair next to every final pmb chunk of namespace "second" whose witnesses (the
# main recorder's pm chunks) are final; it deletes nothing but its own uncommitted .refwip files.  It runs as the
# capture user (the raw tree is its), low priority, in a scope capped at 250 MB and half a core; its own flock
# (/run/lock/rv4_pmb_ref.lock) keeps one run at a time.  One JSON line per chunk plus a summary go to the log.
# cron (ubuntu): 25 * * * * /home/ubuntu/rv4_quality/pmb_ref_hourly.sh
set -u -o pipefail
LOG=/home/ubuntu/rv4_quality/pmb_ref.log
sudo -n systemd-run --quiet --scope -p MemoryMax=250M -p MemorySwapMax=0 -p CPUQuota=50% \
  sudo -n -u rv4capture nice -n 19 ionice -c3 /usr/bin/python3 -I /usr/local/lib/rv4prod/pmb_ref.py compact \
  /srv/rv4prod/raw --aux-ns second --main-ns dev --max-chunks 20 --max-minutes 45 >> "$LOG" 2>&1
rc=$?                                           # (captured first: a $(date) in the echo would reset $?)
echo "$(date -u +%FT%TZ) pmb_ref exit $rc" >> "$LOG"
exit $rc
