#!/usr/bin/env bash
# run_recorder.sh — supervised launcher for recorder_v2 on Linux (the AWS box).
#
# Restarts recorder.py if it ever exits (crash / network death), capped backoff.
# This is the ExecStart target for recorder_v2.service (systemd), and is also fine
# to run by hand:  ./run_recorder.sh
#
# Production profile (tuned for a >=7-day unattended run — see RUNBOOK.md disk budget):
#   --pm-throttle-ms 120   coalesce deep-ladder book churn (state stays current)
#   --spot-throttle-ms 50  cap Binance's ~36 msg/s to ~20/s (still sub-second)
#   --depth-n 10           top-10 book depth per side
#   --book-keepalive-s 1   guarantee <=1s coverage cadence when a market is quiet
#   --gzip-rotate          gzip each UTC day's file on rollover
#   --staleness-s 30       silent-drop trap: reconnect after 30s of book silence
#
# Env overrides:  REC_OUT_DIR, REC_PYTHON, REC_ALSO_M5=1
set -u
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PYTHON="${REC_PYTHON:-python3}"
OUT_DIR="${REC_OUT_DIR:-/var/lib/polybot_recorder/raw}"
LOG_DIR="${REC_LOG_DIR:-/var/lib/polybot_recorder/supervisor}"
mkdir -p "$OUT_DIR" "$LOG_DIR"

ARGS=( "$HERE/recorder.py"
       --out-dir "$OUT_DIR"
       --pm-throttle-ms 120
       --spot-throttle-ms 50
       --depth-n 10
       --book-keepalive-s 1
       --staleness-s 30
       --gzip-rotate )
[ "${REC_ALSO_M5:-0}" = "1" ] && ARGS+=( --also-m5 )

backoff=2
while true; do
  ts="$(date -u +%Y%m%d_%H%M%S)"
  echo "$(date -u +%FT%TZ)  starting: $PYTHON ${ARGS[*]}" | tee -a "$LOG_DIR/supervisor_$ts.log"
  "$PYTHON" "${ARGS[@]}" 2>&1 | tee -a "$LOG_DIR/supervisor_$ts.log"
  code=${PIPESTATUS[0]}
  echo "$(date -u +%FT%TZ)  recorder exited code=$code; restarting in ${backoff}s" | tee -a "$LOG_DIR/supervisor_$ts.log"
  sleep "$backoff"
  backoff=$(( backoff * 2 )); [ "$backoff" -gt 60 ] && backoff=60
done
