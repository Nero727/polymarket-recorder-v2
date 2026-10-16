#!/bin/bash
# Daily chrony extract (DESIGN_QUALITY_OPS.md section B; QMS #129): from the watchdog's root-only health log of the
# previous UTC day, only each line's time and its `chronyc -c tracking` CSV, into an ubuntu-readable file
# /home/ubuntu/rv4_quality/health/chrony_<YYYYMMDD>.jsonl (written once; coverage_hourly.sh uploads it).
# cron (root, /etc/cron.d/rv4-health-chrony): 20 0 * * * root /usr/local/lib/rv4prod/health_chrony.sh
set -u -o pipefail
day=$(date -u -d yesterday +%Y%m%d)
src=/var/lib/rv4prod_health/health_$day.jsonl; dst=/home/ubuntu/rv4_quality/health/chrony_$day.jsonl
[ -e "$dst" ] && exit 0
[ -r "$src" ] || { echo "no health log for $day"; exit 1; }
install -d -o ubuntu -g ubuntu -m 755 /home/ubuntu/rv4_quality/health || exit 1
tmp=$(mktemp /home/ubuntu/rv4_quality/health/.chrony.XXXXXX) || exit 1
python3 -I -c '
import json, sys
for ln in open(sys.argv[1], encoding="utf-8"):
    try:
        r = json.loads(ln)
    except ValueError:
        continue
    print(json.dumps({"t": r.get("t"), "chrony_tracking_csv": r.get("chrony_tracking_csv")}, separators=(",", ":")))
' "$src" > "$tmp" && chown ubuntu:ubuntu "$tmp" && chmod 644 "$tmp" && mv -n "$tmp" "$dst"
rc=$?; rm -f "$tmp"; exit $rc
