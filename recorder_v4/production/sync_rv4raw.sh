#!/bin/bash
# Hourly push of recorder v4's raw capture into the Google Drive folder "Recorder v4 raw" (operator instruction,
# 2026-10-09 and 2026-10-10: "Have the Data of the V4 pushed into a specific folder. A new folder like Task 7 had.").
# Cron (user ubuntu): 35 * * * *   -- away from the hourly chunk rotation (:00) and the Task 7 sync (:15 / :20).
#
# What it uploads, mirroring /srv/rv4prod/raw/<namespace>/ as "Recorder v4 raw/<namespace>/":
#   - every FINALISED chunk: session_*/*.jsonl.gz and its *.manifest.json (written once by the recorder through an
#     atomic rename, never changed afterwards), only when older than 2 minutes; never *.part, *.tmp, locks or orphans;
#   - a dated snapshot of the mutable state (market_registry.json, outcome_ledger.json, each session_manifest.json)
#     under "<namespace>/state/<YYYYMMDD>/", replaced by later runs of the same UTC day.
# Chunks are copied with --immutable (an existing Drive object is never replaced) and then VERIFIED: rclone check
# compares the md5 Drive stores for each uploaded chunk with the local file; any missing or different file makes the
# run exit 1 and is logged.  It never deletes or modifies anything, locally or on Drive (no pruning).
# Serialized with flock; nothing is staged on the local disk except the few small state snapshots.
set -u -o pipefail
LOG=/home/ubuntu/.config/gdrive/sync_rv4raw.log
LOCK=/home/ubuntu/.config/gdrive/sync_rv4raw.lock
SRC=/srv/rv4prod/raw
DEST="drive:Recorder v4 raw"
NS=dev
fail() { echo "  FAILED: $*"; echo "[$(date -u +'%F %T UTC')] rv4raw sync ABORTED"; exit 1; }
{
  echo "[$(date -u +'%F %T UTC')] rv4raw sync START"
  exec 9> "$LOCK" || fail "cannot open the lock file"
  flock -n 9 || { echo "  another run is still active; skipped"; echo "[$(date -u +'%F %T UTC')] rv4raw sync SKIPPED"; exit 0; }
  T=$(mktemp -d) || fail "mktemp"
  trap 'rm -rf "$T"' EXIT
  [ -d "$SRC/$NS" ] || fail "no readable $SRC/$NS"
  # finalised chunk files older than 2 minutes, relative to the namespace directory
  (cd "$SRC/$NS" && find . -mindepth 2 -maxdepth 2 -path './session_*/*' -type f \
     \( -name '*.jsonl.gz' -o -name '*.manifest.json' \) ! -name '*.tmp' -mmin +2 -printf '%P\n' | sort) \
     > "$T/files.txt" || fail "listing the finalised chunks"
  n=$(wc -l < "$T/files.txt")
  echo "  finalised files on the box: $n"
  if [ "$n" -gt 0 ]; then
    rclone copy "$SRC/$NS" "$DEST/$NS" --files-from "$T/files.txt" --immutable --transfers 2 --checkers 4 \
      --stats-one-line --stats=60s || fail "rclone copy exit $? (some files may be uploaded; next run continues)"
    rclone check "$SRC/$NS" "$DEST/$NS" --files-from "$T/files.txt" --one-way \
      --missing-on-dst "$T/missing.txt" --differ "$T/differ.txt" > "$T/check.out" 2>&1
    rc=$?
    miss=$(wc -l < "$T/missing.txt" 2>/dev/null || echo "?"); dif=$(wc -l < "$T/differ.txt" 2>/dev/null || echo "?")
    echo "  md5 check: $n files, missing on Drive $miss, different $dif (rclone check exit $rc)"
    [ "$rc" = "0" ] && [ "$miss" = "0" ] && [ "$dif" = "0" ] || { head -n 20 "$T/missing.txt" "$T/differ.txt"; fail "verification"; }
  fi
  # dated snapshots of the mutable state (atomically replaced by the recorder, so a copy is a consistent version)
  day=$(date -u +%Y%m%d)
  mkdir "$T/state" || fail "state directory"
  for f in market_registry.json outcome_ledger.json; do
    [ -f "$SRC/$NS/$f" ] && cp "$SRC/$NS/$f" "$T/state/$f"
  done
  for m in "$SRC/$NS"/session_*/session_manifest.json; do
    [ -f "$m" ] && cp "$m" "$T/state/$(basename "$(dirname "$m")").session_manifest.json"
  done
  for s in "$T"/state/*.json; do
    [ -e "$s" ] || continue
    python3 -I -c "import json, sys; json.load(open(sys.argv[1]))" "$s" || fail "state snapshot $(basename "$s") is not valid JSON"
  done
  rclone copy "$T/state" "$DEST/$NS/state/$day" --stats-one-line || fail "state snapshot upload exit $?"
  echo "  state snapshots: $(ls "$T/state" | wc -l) file(s) -> $NS/state/$day"
  echo "  Drive folder now: $(rclone size "$DEST" 2>/dev/null | tail -1)"
  echo "[$(date -u +'%F %T UTC')] rv4raw sync DONE"
} >> "$LOG" 2>&1
