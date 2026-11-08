#!/bin/bash
# Hourly union windows (union_windows.py; DESIGN_RESEARCH_READY.md H1 step 5: C6 as approved at QMS #171, the
# closed-session evidence of #172): every segments result of the main sessions gets its union record, oldest due
# first.  Read-only on the raw tree, the m-index, the coverage files, the session_boot copies and the seals.
#   - Silent in the nightly maintenance window (00:00-02:59 UTC), like the worker.  CUTOFF is 23:58 UTC: the scope is
#     launched with RuntimeMaxSec chosen so that its enforced end (RuntimeMaxSec + TimeoutStopSec, SIGTERM then
#     SIGKILL) lies before CUTOFF; with less than MIN_S left nothing is launched.
#   - One capped scope: 300 MiB, no swap, one core (#188: half a core until 2026-11; it timed out at 900 s on 10-25
#     twice, 10-28 and 11-04, and holds the heavy lock while it runs), nice 19, ionice idle, RuntimeMaxSec at most
#     900.  #188r1 R3: its own failed scope is cleared only after its status and outcome record are durable.  The Python
#     process takes the heavy lock (flock -n) on its own descriptor for its whole life (busy: exit 75, deferred), so
#     the worker's G10 and the m-index batch never run at the same time; rclone (the Drive reads of chunks that left
#     the box) runs as its child inside the scope and inherits the descriptor.
#   - The producer starts a result only with 450 s left before its deadline (RuntimeMaxSec - 30 s), at most MAX that
#     read chunks per run; each result's attempt record (union/.attempts) says when it is due again (an unchanged
#     result that read chunks backs off 6 h doubling, at most 7 days; one killed inside the run backs off as an
#     error).  Exit 2: some results raised (recorded in their attempt records; the others ran).
#   - The run's outcome goes to this log and to union/.status/last_run.json (atomic).
# cron (ubuntu): 27,57 * * * * /home/ubuntu/rv4_quality/union_windows_hourly.sh >> /home/ubuntu/rv4_quality/union_windows_hourly.log 2>&1
set -u -o pipefail
Q=/home/ubuntu/rv4_quality; OUT=$Q/union; RAW=/srv/rv4prod/raw; MAX=${MAX:-3}
LOCK=$Q/.heavy.lock; STOP_S=10; MIN_S=480                 # the producer needs 450 s to start a result
SEALS=/var/lib/rv4_seal; DRIVE="drive:Recorder v4 raw"
now() { date -u +%FT%TZ; }
case $(date -u +%H) in 00|01|02) exit 0;; esac
exec 8> $Q/.union_windows.lock
flock -n 8 || { echo "$(now) previous run still active; skipped"; exit 0; }
CUTOFF=$(( ($(date +%s) / 86400 + 1) * 86400 - 120 ))
mkdir -p $OUT/.status
status() {                              # $1 outcome, $2 detail: written atomically
  printf '{"tool": "union_windows_hourly.sh", "at_utc": "%s", "outcome": "%s", "detail": "%s"}\n' "$(now)" "$1" "$2" \
    > $OUT/.status/last_run.json.tmp && mv -f $OUT/.status/last_run.json.tmp $OUT/.status/last_run.json
}
l=$(( CUTOFF - $(date +%s) - STOP_S ))
[ $l -ge $MIN_S ] || { echo "$(now) too close to the maintenance window; not run"; status deferred "maintenance window"; exit 0; }
s=900; [ $l -lt $s ] && s=$l
U=rv4-union-$(date +%s%N)
t=$(date +%s)
sudo -n systemd-run --quiet --scope --unit $U -p MemoryMax=300M -p MemorySwapMax=0 -p CPUQuota=100% \
  -p RuntimeMaxSec=$s -p TimeoutStopSec=$STOP_S sudo -n -u ubuntu nice -n 19 ionice -c3 \
  /usr/bin/python3 -I $Q/union_windows.py run $Q/segments $OUT --raw $RAW --mindex $Q/mindex --cov $Q/coverage \
  --boot $Q/health --seals $SEALS --drive "$DRIVE" --lock $LOCK --max $MAX --deadline $(( t + s - 30 ))
rc=$?
res=$(systemctl show -p Result --value $U.scope 2>/dev/null)
case $rc in
  0) status done "" ;;
  2) echo "$(now) some results raised; see their attempt records"; status errors "some results raised" ;;
  75) echo "$(now) the heavy lock is busy; deferred"; status deferred "heavy lock busy" ;;
  *) echo "$(now) exit $rc ($res)"; status failed "exit $rc (${res:-unknown})" ;;
esac
sok=$?                                  # the status publication (its tmp write and rename)
# #188r1 R3: this run's own failed scope is reset only after the status was published and synced AND its outcome
# record (exact scope, time, exit, Result) was appended and fsynced; on any error it stays failed.
case $res in success|"") ;; *)
  O=$Q/health/scope_outcomes.jsonl
  if [ $sok = 0 ] && sync $OUT/.status/last_run.json \
     && printf '{"t": %s, "job": "union", "scope": "%s.scope", "exit": %s, "result": "%s"}\n' "$(date +%s.%N)" "$U" \
          "$rc" "$res" >> $O && sync $O; then
    sudo -n systemctl reset-failed $U.scope 2>/dev/null
  else
    echo "$(now) scope $U.scope result $res: status or outcome NOT recorded; left failed"
  fi;;
esac
exit 0
