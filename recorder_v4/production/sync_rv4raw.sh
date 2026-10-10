#!/bin/bash
# Daily push of recorder v4's raw capture into the Google Drive folder "Recorder v4 raw" (operator instruction,
# 2026-10-09 and 2026-10-10: "Have the Data of the V4 pushed into a specific folder. A new folder like Task 7 had.").
# Cron (user ubuntu): 35 0 * * *   -- once a day (operator, 2026-10-10), after the Task 7 sync at 00:20.
#
# What it uploads, mirroring /srv/rv4prod/raw/<namespace>/ as "Recorder v4 raw/<namespace>/":
#   - every FINALISED chunk: session_*/*.jsonl.gz and its *.manifest.json (written once by the recorder through an
#     atomic rename, never changed afterwards), only when older than 2 minutes; never *.part, *.tmp, locks or orphans;
#   - a dated snapshot of the mutable state (market_registry.json, outcome_ledger.json, each session_manifest.json)
#     under "<namespace>/state/<YYYYMMDD>/", replaced by later runs of the same UTC day.
# Chunks are copied with --immutable (an existing Drive object is never replaced) and then VERIFIED: rclone check
# compares the md5 Drive stores for each uploaded chunk with the local file; any missing or different file makes the
# run exit 1 and is logged.  Nothing is ever deleted on Drive.
# LOCAL CLEANUP (operator, 2026-10-10: "delete when its been fully uploaded to drive"), in the style of prune_csv.sh:
# after a successful verification, every finalised chunk/manifest older than RETAIN_MIN, and every rotated v4
# legacy-format day file (raw_v4/recorder_*.jsonl.gz, no .jsonl beside it) older than RETAIN_MIN, is deleted ONLY if
# its local md5 equals the md5 Drive stores for the same file ("Recorder v4 raw" / "Task 7 GM Data").  Anything not
# on Drive or different is KEPT and logged.  The last RETAIN_MIN minutes stay on the box.  The open .part files,
# session manifests, registry and ledger are never touched.  DRYRUN=1 logs what would be deleted, deletes nothing.
# Serialized with flock; nothing is staged on the local disk except the few small state snapshots.
set -u -o pipefail
LOG=/home/ubuntu/.config/gdrive/sync_rv4raw.log
LOCK=/home/ubuntu/.config/gdrive/sync_rv4raw.lock
SRC=/srv/rv4prod/raw
DEST="drive:Recorder v4 raw"
NS=dev
LEGACY=/var/lib/polybot_recorder/raw_v4
LEGACY_DEST="drive:Task 7 GM Data"
RETAIN_MIN=${RETAIN_MIN:-1440}                       # keep the last 24 h on the box
DRYRUN=${DRYRUN:-0}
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
  # --- local cleanup: delete only what Drive holds byte-identically (md5), keep the last RETAIN_MIN minutes
  rclone md5sum "$DEST/$NS" > "$T/remote_raw.md5" || fail "listing Drive md5 (nothing deleted)"
  rclone md5sum "$LEGACY_DEST" > "$T/remote_legacy.md5" || fail "listing Drive md5 of the legacy folder (nothing deleted)"
  del=0; delb=0; kept=0
  prune() {   # prune LOCALFILE NAME_ON_DRIVE MD5_LIST
    local f=$1 rel=$2 list=$3 l r sz
    r=$(awk -v n="$rel" '{h=$1; sub(/^[0-9a-f]+  /, ""); if ($0 == n) {print h; exit}}' "$list")
    l=$(md5sum "$f" | cut -c1-32) || { echo "  KEEP (local md5 failed): $rel"; kept=$((kept+1)); return; }
    if [ -n "$r" ] && [ "$r" = "$l" ]; then
      sz=$(stat -c %s "$f")
      if [ "$DRYRUN" = "1" ]; then
        echo "  WOULD DELETE (md5 verified on Drive): $rel"
      elif sudo -n rm -f -- "$f"; then
        echo "  DELETED (md5 verified on Drive): $rel"
      else
        echo "  KEEP (rm failed): $rel"; kept=$((kept+1)); return
      fi
      del=$((del+1)); delb=$((delb+sz))
    else
      echo "  KEEP (${r:+md5 differs from Drive}${r:-not on Drive}): $rel"; kept=$((kept+1))
    fi
  }
  while IFS= read -r rel; do
    case "$rel" in session_*/*.jsonl.gz|session_*/*.manifest.json) ;; *) continue ;; esac
    case "$rel" in *..*|*/*/*|session_manifest.json|*/session_manifest.json) continue ;; esac
    prune "$SRC/$NS/$rel" "$rel" "$T/remote_raw.md5"
  done < <(cd "$SRC/$NS" && find . -mindepth 2 -maxdepth 2 -path './session_*/*' -type f \
             \( -name '*.jsonl.gz' -o -name '*.manifest.json' \) -mmin +"$RETAIN_MIN" -printf '%P\n' | sort)
  for f in "$LEGACY"/recorder_*_*.jsonl.gz; do
    [ -f "$f" ] || continue
    [ -e "${f%.gz}" ] && continue                      # the recorder is still compressing that day file
    [ -n "$(find "$f" -mmin +"$RETAIN_MIN")" ] || continue
    prune "$f" "$(basename "$f")" "$T/remote_legacy.md5"
  done
  echo "  local cleanup: $([ "$DRYRUN" = 1 ] && echo 'DRY RUN, would delete' || echo deleted) $del file(s)" \
       "($((delb / 1000000)) MB), kept $kept; disk free now $(df -h / | awk 'NR==2{print $4}')"
  echo "  Drive folder now: $(rclone size "$DEST" 2>/dev/null | tail -1)"
  echo "[$(date -u +'%F %T UTC')] rv4raw sync DONE"
} >> "$LOG" 2>&1
