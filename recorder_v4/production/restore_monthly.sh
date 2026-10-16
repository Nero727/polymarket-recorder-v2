#!/bin/bash
# Monthly restore test (DESIGN_QUALITY_OPS.md section D; QMS #129 R6): the newest UTC day whose seals are complete (or
# empty) in BOTH namespaces and whose next-day seals exist is restored from Drive as day:<D> (the full day check); if
# no such day exists, each namespace's newest such day is restored as day:<D>/<ns>, which is a PARTIAL check (one
# namespace) and is logged as partial.  restore_test.sh serializes with the hourly validation (heavy lock) and its
# supervisor enforces the scratch, memory, CPU, disk and time limits.  Also run by hand after any change of the chunk
# format, pmb_ref's format or the restore tool.
# cron (ubuntu): 30 3 3 * * /home/ubuntu/rv4_quality/restore_monthly.sh >> /home/ubuntu/rv4_quality/restore.log 2>&1
set -u -o pipefail
Q=/home/ubuntu/rv4_quality; SEALS=/var/lib/rv4_seal
ok() {   # ok NS DAY: 0 when NS's seal of DAY is complete or empty and NS's seal of DAY+1 exists
  local nxt; nxt=$(date -u -d "$2 + 1 day" +%Y%m%d)
  [ -e $SEALS/$1/$nxt.json ] && python3 -I -c "import json, sys; sys.exit(0 if json.load(open(sys.argv[1])).get('status') in ('complete', 'empty') else 1)" $SEALS/$1/$2.json 2>/dev/null
}
days() { ls $SEALS/$1 2>/dev/null | sed -n 's/^\([0-9]\{8\}\)\.json$/\1/p' | sort -r; }
echo "[$(date -u +'%F %T UTC')] monthly restore START"
for d in $(days dev); do
  if ok dev $d && ok second $d; then
    echo "  full day check: day:$d"; $Q/restore_test.sh day:$d; exit $?
  fi
done
rc=0
for ns in dev second; do
  for d in $(days $ns); do
    if ok $ns $d; then
      echo "  PARTIAL check (namespace $ns only; no day is complete in both): day:$d/$ns"
      $Q/restore_test.sh day:$d/$ns || rc=1
      break
    fi
  done
done
echo "[$(date -u +'%F %T UTC')] monthly restore END (partial)"
exit $rc
