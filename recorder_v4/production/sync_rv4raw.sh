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
# after a successful verification, every ORDINARY finished chunk pair older than RETAIN_MIN (X.jsonl.gz + its
# X.manifest.json with status=complete, part_kept=false, and no X.jsonl.part / X.recovered.* beside it -- QMS #110),
# and every rotated v4 legacy-format day file (raw_v4/recorder_*.jsonl.gz, no .jsonl beside it) older than RETAIN_MIN,
# is deleted ONLY if its local md5 equals the md5 Drive stores for the same file ("Recorder v4 raw" / "Task 7 GM
# Data"); a pair is deleted only when both files match.  Anything not on Drive or different is KEPT and logged.  The
# last RETAIN_MIN minutes stay on the box.  Failure/recovery markers, retained spools, open .part files, session
# manifests, registry and ledger are never touched.  DRYRUN=1 logs what would be deleted, deletes nothing.
# Serialized with flock; nothing is staged on the local disk except the few small state snapshots.
# Rev 7 stage 2/3 (QMS #120, #124): full backup chunks (pmb_*.jsonl.gz) are never uploaded and never pruned here;
# in namespace "second" the list of pmb_stage3.py uploads is added: every source manifest (pmb_*.manifest.json), every
# complete reference pair (pmb_*.ref.gz + pmb_*.ref.manifest.json), and, as the fallback, a full chunk still without a
# complete pair 36 h after its end.  Deletion of backup files is done only by pmb_stage3.sh (02:15, this lock).
set -u -o pipefail
LOG=/home/ubuntu/.config/gdrive/sync_rv4raw.log
LOCK=/home/ubuntu/.config/gdrive/sync_rv4raw.lock
SRC=/srv/rv4prod/raw
DEST="drive:Recorder v4 raw"
NAMESPACES=${NAMESPACES:-"dev second m5"}     # rev 7: the main recorder (dev) and the second process; m5 (2026-11-16): the 5-minute markets' process
LEGACY=/var/lib/polybot_recorder/raw_v4
LEGACY_DEST="drive:Task 7 GM Data"
RETAIN_MIN=${RETAIN_MIN:-1440}                       # keep the last 24 h on the box
SEALS=/var/lib/rv4_seal                              # day seals, <namespace>/<YYYYMMDD>.json (QMS #127r1, #128)
PMB_LOCK=/run/lock/rv4_pmb_ref.lock                  # the hourly compaction's lock (pmb_ref.py, non-blocking there)
DRYRUN=${DRYRUN:-0}
fail() { echo "  FAILED: $*"; echo "[$(date -u +'%F %T UTC')] rv4raw sync ABORTED"; exit 1; }
{
  echo "[$(date -u +'%F %T UTC')] rv4raw sync START"
  exec 9> "$LOCK" || fail "cannot open the lock file"
  flock -n 9 || { echo "  another run is still active; skipped"; echo "[$(date -u +'%F %T UTC')] rv4raw sync SKIPPED"; exit 0; }
  T=$(mktemp -d) || fail "mktemp"
  trap 'rm -rf "$T"' EXIT
  rclone md5sum "$LEGACY_DEST" > "$T/remote_legacy.md5" || fail "listing Drive md5 of the legacy folder (nothing deleted)"
  del=0; delb=0; kept=0
  for NS in $NAMESPACES; do
  if [ ! -d "$SRC/$NS" ]; then
    [ "$NS" = dev ] && fail "no readable $SRC/$NS"
    echo "  namespace $NS: not present yet; skipped"; continue
  fi
  echo "  --- namespace $NS"
  # finalised chunk files older than 2 minutes, relative to the namespace directory
  (cd "$SRC/$NS" && find . -mindepth 2 -maxdepth 2 -path './session_*/*' -type f \
     \( -name '*.jsonl.gz' -o -name '*.manifest.json' \) ! -name '*.tmp' ! -name 'pmb_*' -mmin +2 -printf '%P\n' | sort) \
     > "$T/files.txt" || fail "listing the finalised chunks"
  if [ "$NS" = second ]; then                         # rev 7 stage 3: the backup's reference files (QMS #124)
    python3 -I /usr/local/lib/rv4prod/pmb_stage3.py uploads "$SRC/$NS" > "$T/pmb_uploads.txt" \
      || fail "listing the backup reference files (nothing uploaded or deleted)"
    cat "$T/pmb_uploads.txt" >> "$T/files.txt" && sort -u -o "$T/files.txt" "$T/files.txt" || fail "upload list"
    echo "  backup reference files listed: $(wc -l < "$T/pmb_uploads.txt")"
  fi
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
  rm -rf "$T/state"; mkdir "$T/state" || fail "state directory"
  # QMS #110: every copy that should exist must succeed (fail closed), and the uploaded snapshot is verified
  for f in market_registry.json outcome_ledger.json; do
    if [ -e "$SRC/$NS/$f" ]; then cp "$SRC/$NS/$f" "$T/state/$f" || fail "copying $f"; fi
  done
  for m in "$SRC/$NS"/session_*/session_manifest.json; do
    [ -e "$m" ] || continue
    cp "$m" "$T/state/$(basename "$(dirname "$m")").session_manifest.json" || fail "copying $m"
  done
  for s in "$T"/state/*.json; do
    [ -e "$s" ] || continue
    python3 -I -c "import json, sys; json.load(open(sys.argv[1]))" "$s" || fail "state snapshot $(basename "$s") is not valid JSON"
  done
  rclone copy "$T/state" "$DEST/$NS/state/$day" --stats-one-line || fail "state snapshot upload exit $?"
  rclone check "$T/state" "$DEST/$NS/state/$day" --one-way > /dev/null 2>&1 || fail "state snapshot md5 check"
  echo "  state snapshots: $(ls "$T/state" | wc -l) file(s) -> $NS/state/$day (md5 verified)"
  # --- day seals (DESIGN_RESTORE.md section 1; QMS #127r1, #128 R2): every unsealed day up to yesterday that still has
  # files on the box, from the local chunks, BEFORE the local cleanup below; uploaded with --immutable (a seal on Drive
  # is never replaced) and md5-verified.  The cleanup deletes a pair only when its day's seal is on Drive md5-equal to
  # the local seal (checked per pair below), so a failed or missing seal keeps that day's chunks; the next run retries.
  # An incomplete seal is uploaded like any other; it records the day, it certifies nothing.  The compaction's lock is
  # held while sealing (QMS #128r1), so no compaction writes .refwip files meanwhile (one found is a real leftover).
  : > "$T/seal.out"
  locked=1
  if [ -e "$PMB_LOCK" ]; then
    exec 6< "$PMB_LOCK" && flock -w 1800 6 || { locked=0; echo "compaction lock not obtained in 30 min" > "$T/seal.out"; }
  fi
  if [ $locked = 1 ] && python3 -I /usr/local/lib/rv4prod/rv4_seal.py "$SRC" "$NS" "$SEALS" --catch-up > "$T/seal.out" 2>&1 \
     && rclone copy "$SEALS/$NS" "$DEST/$NS/seal" --immutable -q \
     && rclone check "$SEALS/$NS" "$DEST/$NS/seal" --one-way > /dev/null 2>&1; then
    echo "  seals: $(cut -c1-300 "$T/seal.out" | tr '\n' ' ')"
  else
    echo "  SEAL FAILED (unsealed days keep their chunks): $(cut -c1-300 "$T/seal.out" | tr '\n' ' ')"
  fi
  [ -e "$PMB_LOCK" ] && exec 6<&-                     # release the compaction lock
  # --- local cleanup: delete only what Drive holds byte-identically (md5), keep the last RETAIN_MIN minutes.
  # QMS #110: only ORDINARY finished chunk pairs are pruned -- X.jsonl.gz together with X.manifest.json, where the
  # manifest says status=complete and part_kept=false, its gz is X.jsonl.gz, and no X.jsonl.part and no X.recovered.*
  # file exists.  Failure/recovery markers (*.failed.manifest.json, *.recovered.*), retained spools and anything a
  # retained spool depends on are never pruned (raw_capture's recovery skips a spool only while its marker exists).
  rclone md5sum "$DEST/$NS" > "$T/remote_raw.md5" || fail "listing Drive md5 (nothing deleted)"
  on_drive() {   # on_drive LOCALFILE NAME_ON_DRIVE MD5_LIST: 0 when Drive holds the identical bytes
    local r l
    r=$(awk -v n="$2" '{h=$1; sub(/^[0-9a-f]+  /, ""); if ($0 == n) {print h; exit}}' "$3")
    l=$(md5sum "$1" | cut -c1-32) || return 1
    [ -n "$r" ] && [ "$r" = "$l" ]
  }
  sealed() {     # sealed YYYYMMDD: 0 when that day's seal is on Drive md5-equal to the local seal (QMS #128 R2)
    [ -f "$SEALS/$NS/$1.json" ] && on_drive "$SEALS/$NS/$1.json" "seal/$1.json" "$T/remote_raw.md5"
  }
  remove() {     # remove LOCALFILE LABEL
    local sz; sz=$(stat -c %s "$1")
    if [ "$DRYRUN" = "1" ]; then echo "  WOULD DELETE (md5 verified on Drive): $2"
    elif sudo -n rm -f -- "$1"; then echo "  DELETED (md5 verified on Drive): $2"
    else echo "  KEEP (rm failed): $2"; kept=$((kept+1)); return 1; fi
    del=$((del+1)); delb=$((delb+sz))
  }
  python3 -I - "$SRC/$NS" "$RETAIN_MIN" > "$T/pairs.tsv" <<'PY' || fail "selecting prunable chunk pairs (nothing deleted)"
import glob, json, os, sys, time
root, retain_s = sys.argv[1], int(sys.argv[2]) * 60
for man in sorted(glob.glob(os.path.join(root, "session_*", "*.manifest.json"))):
    name = os.path.basename(man)
    if name == "session_manifest.json" or ".failed." in name or ".recovered." in name or name.startswith("pmb_"):
        continue
    stem = man[:-len(".manifest.json")]
    gz = stem + ".jsonl.gz"
    try:
        m = json.load(open(man))
    except ValueError:
        continue
    if m.get("status") != "complete" or m.get("part_kept") is not False or m.get("gz") != os.path.basename(gz):
        continue
    if not os.path.isfile(gz) or os.path.exists(stem + ".jsonl.part") or glob.glob(glob.escape(stem) + ".recovered.*"):
        continue
    if time.time() - os.path.getmtime(gz) < retain_s:
        continue
    print(os.path.relpath(gz, root) + "\t" + os.path.relpath(man, root))
PY
  while IFS=$'\t' read -r grel mrel; do
    case "$grel$mrel" in *..*) continue ;; esac
    d=$(basename "$grel" | awk -F_ '{print substr($(NF-1), 1, 8)}')      # <stream>_<session>_<YYYYMMDDHH>_<part>
    if ! sealed "$d"; then echo "  KEEP (day $d has no seal on Drive): $grel"; kept=$((kept+1)); continue; fi
    if on_drive "$SRC/$NS/$grel" "$grel" "$T/remote_raw.md5" && on_drive "$SRC/$NS/$mrel" "$mrel" "$T/remote_raw.md5"; then
      remove "$SRC/$NS/$grel" "$grel" && remove "$SRC/$NS/$mrel" "$mrel"
    else
      echo "  KEEP (pair not identical on Drive): $grel"; kept=$((kept+1))
    fi
  done < "$T/pairs.tsv"
  done                                                # rev 7: end of the per-namespace loop
  for f in "$LEGACY"/recorder_*_*.jsonl.gz; do
    [ -f "$f" ] || continue
    [ -e "${f%.gz}" ] && continue                      # the recorder is still compressing that day file
    [ -n "$(find "$f" -mmin +"$RETAIN_MIN")" ] || continue
    if on_drive "$f" "$(basename "$f")" "$T/remote_legacy.md5"; then remove "$f" "$(basename "$f")"
    else echo "  KEEP (not identical on Drive): $(basename "$f")"; kept=$((kept+1)); fi
  done
  echo "  local cleanup: $([ "$DRYRUN" = 1 ] && echo 'DRY RUN, would delete' || echo deleted) $del file(s)" \
       "($((delb / 1000000)) MB), kept $kept; disk free now $(df -h / | awk 'NR==2{print $4}')"
  echo "  Drive folder now: $(rclone size "$DEST" 2>/dev/null | tail -1)"
  echo "[$(date -u +'%F %T UTC')] rv4raw sync DONE"
} >> "$LOG" 2>&1
