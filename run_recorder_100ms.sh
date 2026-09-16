#!/usr/bin/env bash
# run_recorder_100ms.sh — supervised launcher, 2026-08-12 profile per operator:
#   m15 ONLY (no --also-m5) | --pm-throttle-ms 100 (was 120) | --depth-n 999 = full book
#   (event-driven: throttle is the min gap between logged book lines per leg)
set -u
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PYTHON="${REC_PYTHON:-python3}"
OUT_DIR="${REC_OUT_DIR:-/var/lib/polybot_recorder/raw}"
LOG_DIR="${REC_LOG_DIR:-/var/lib/polybot_recorder/supervisor}"
mkdir -p "$OUT_DIR" "$LOG_DIR"
ARGS=( "$HERE/recorder.py" --out-dir "$OUT_DIR"
       --pm-throttle-ms 100 --spot-throttle-ms 50 --depth-n 999
       --book-keepalive-s 1 --staleness-s 30 --gzip-rotate )
backoff=2
while true; do
  ts="$(date -u +%Y%m%d_%H%M%S)"
  echo "$(date -u +%FT%TZ)  starting: $PYTHON ${ARGS[*]}" | tee -a "$LOG_DIR/supervisor_$ts.log"
  "$PYTHON" "${ARGS[@]}" 2>&1 | tee -a "$LOG_DIR/supervisor_$ts.log"
  code=${PIPESTATUS[0]}
  echo "$(date -u +%FT%TZ)  recorder exited code=$code; restarting in ${backoff}s" | tee -a "$LOG_DIR/supervisor_$ts.log"
  sleep "$backoff"; backoff=$(( backoff * 2 )); [ "$backoff" -gt 60 ] && backoff=60
done
