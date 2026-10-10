#!/bin/bash
# Daily push of the completed day's capture into the Drive folder "Task 7 GM Data".
# Cron: 20 0 * * *              -> yesterday (completed, already gzip-rotated)
#       15 4,10,16,22 * * * today -> current day partial snapshot
# This folder is the SOLE Drive destination for capture from 2026-09-16 onward.
#
# Accumulates one book file per recorder session + one trades file per UTC day. rclone copy skips identical bytes but
# UPDATES a remote object whose size/modtime differ -- that is how the growing current-day snapshots advance. This is
# not an immutable raw-archive replication (header corrected 2026-10-10, QMS #107r1).
# Snapshot-then-upload: live files are appended continuously, so we stream a byte-exact prefix ending on the last
# complete line into gzip rather than uploading a moving file handle.
# QMS #107/#107r1 (2026-10-10): recorder_v4's legacy-format log in RAW4 is included; a .gz beside its source .jsonl is
# unfinished, so the source is snapshotted instead; every staging step is checked and validated, and ANY failure aborts
# the whole attempt before upload (nothing partial ever reaches rclone); a 3 GB free-space reserve is kept on the
# staging filesystem; overlapping runs are serialized; an upload failure exits nonzero. Originals are never modified.
set -u -o pipefail
LOG=/home/ubuntu/.config/gdrive/sync_task7.log
LOCK=/home/ubuntu/.config/gdrive/sync_task7.lock
RAW=/var/lib/polybot_recorder/raw
RAW4=/var/lib/polybot_recorder/raw_v4          # recorder_v4 legacy-format log (2026-10-10, QMS #107)
TR=/var/lib/polybot_recorder/trades_raw
DEST="drive:Task 7 GM Data"
RESERVE_B=3000000000                           # free bytes that must remain on the staging filesystem
ARG="${1:-yesterday}"                       # "today" | "yesterday" | explicit YYYYMMDD
case "$ARG" in
  today)     DAY=$(date -u +%Y%m%d) ;;
  yesterday) DAY=$(date -u -d yesterday +%Y%m%d) ;;
  *)         DAY="$ARG" ;;
esac
SNAP=""

# byte offset just past the final newline (memory-safe: seeks backward, never loads file)
last_nl() { python3 - "$1" <<'PY'
import sys
p=sys.argv[1]
with open(p,"rb") as f:
    f.seek(0,2); size=f.tell(); pos=size; ch=65536
    while pos>0:
        step=min(ch,pos); pos-=step; f.seek(pos)
        i=f.read(step).rfind(b"\n")
        if i!=-1: print(pos+i+1); break
    else: print(0)
PY
}

fail() { echo "  FAILED: $*; originals kept"; echo "[$(date -u +'%F %T UTC')] task7 sync ABORTED"; exit 1; }

# room BYTES: true when the staging filesystem keeps RESERVE_B free after writing BYTES more
room() {
  local avail
  avail=$(df -B1 --output=avail "$SNAP" | tail -n 1 | tr -d ' ') || return 1
  [ -n "$avail" ] && [ "$avail" -ge $(( $1 + RESERVE_B )) ]
}

# stage_prefix SRC OUT: gzip the complete-line prefix of SRC into OUT and validate it.
# 0 staged and valid; 2 no complete line yet; 3 not enough room; 1 any other failure.
stage_prefix() {
  local src=$1 out=$2 len n last
  len=$(last_nl "$src") || return 1
  case "$len" in ''|*[!0-9]*) return 1;; esac
  [ "$len" -gt 0 ] || return 2
  room "$len" || return 3                                       # worst case: incompressible prefix
  head -c "$len" "$src" | gzip -c > "$out" || return 1
  n=$(gzip -dc "$out" | wc -c) || return 1
  [ "$n" -eq "$len" ] || return 1                               # the whole declared prefix was read and compressed
  last=$(gzip -dc "$out" | tail -c 1 | od -An -tx1 | tr -d ' \n') || return 1
  [ "$last" = "0a" ] || return 1                                # and it ends on the declared line boundary
}

{
  echo "[$(date -u +'%F %T UTC')] task7 sync START (day=$DAY)"
  exec 9> "$LOCK" || fail "cannot open the lock file -- nothing uploaded"
  flock -w 900 9 || fail "another sync run holds the lock -- nothing uploaded"
  SNAP=$(mktemp -d) || fail "mktemp -- nothing uploaded"
  trap 'rm -rf "$SNAP"' EXIT
  n=0
  # --- books: prefer a finished rotated .gz; otherwise snapshot the .jsonl
  for f in "$RAW"/recorder_*_"${DAY}".jsonl.gz "$RAW4"/recorder_*_"${DAY}".jsonl.gz; do
    [ -e "$f" ] || continue
    # the recorder deletes the .jsonl only after compressing it, so a .gz beside its .jsonl is still being written
    # (or was interrupted): the intact .jsonl is snapshotted below instead; a .gz failing -t is never uploaded.
    [ -e "${f%.gz}" ] && { echo "  book(gz not final, using source) $(basename "$f")"; continue; }
    gzip -t "$f" 2> /dev/null || { echo "  book(gz FAILS integrity test, not uploaded) $(basename "$f")"; continue; }
    out="$SNAP/$(basename "$f")"
    [ ! -e "$out" ] || fail "duplicate staged name $(basename "$f") -- nothing uploaded"
    sz=$(stat -c %s "$f") || fail "size of $(basename "$f") -- nothing uploaded"
    room "$sz" || fail "the 3 GB staging reserve would not remain -- nothing uploaded"
    cp "$f" "$out" || fail "copy of $(basename "$f") -- nothing uploaded"
    { cmp -s "$f" "$out" && gzip -t "$out" 2> /dev/null; } || fail "staged $(basename "$f") does not validate -- nothing uploaded"
    echo "  book(gz) $(basename "$f")"; n=$((n+1))
  done
  for f in "$RAW"/recorder_*_"${DAY}".jsonl "$RAW4"/recorder_*_"${DAY}".jsonl; do
    [ -e "$f" ] || continue
    out="$SNAP/$(basename "$f").gz"
    [ -e "$out" ] && continue                                   # its finished .gz was staged above
    stage_prefix "$f" "$out"; rc=$?
    case $rc in
      0) echo "  book(snapshot) $(basename "$out")"; n=$((n+1)) ;;
      2) rm -f "$out"; echo "  book(no complete line yet) $(basename "$f")" ;;
      3) fail "the 3 GB staging reserve would not remain for $(basename "$f") -- nothing uploaded" ;;
      *) fail "snapshot of $(basename "$f") -- nothing uploaded" ;;
    esac
  done
  # --- trades: sidecar never gzips, so snapshot + compress a copy
  tf="$TR/venue_trades_${DAY}.jsonl"
  if [ -e "$tf" ]; then
    out="$SNAP/$(basename "$tf").gz"
    stage_prefix "$tf" "$out"; rc=$?
    case $rc in
      0) echo "  trades $(basename "$out")"; n=$((n+1)) ;;
      2) rm -f "$out"; echo "  trades(no complete line yet) $(basename "$tf")" ;;
      3) fail "the 3 GB staging reserve would not remain for $(basename "$tf") -- nothing uploaded" ;;
      *) fail "snapshot of $(basename "$tf") -- nothing uploaded" ;;
    esac
  fi

  if [ "$n" -eq 0 ]; then echo "  nothing found for $DAY — nothing uploaded"; else
    rclone copy "$SNAP" "$DEST" --transfers 3 --stats-one-line --stats=30s || fail "rclone copy exit $? (the upload may be partial)"
    echo "  uploaded $n file(s); remote now: $(rclone size "$DEST" 2>/dev/null | tail -1)"
  fi
  echo "[$(date -u +'%F %T UTC')] task7 sync DONE"
} >> "$LOG" 2>&1
