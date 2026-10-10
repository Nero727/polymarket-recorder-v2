#!/bin/bash
# Second pass of the operator's "Delete the old files please" (2026-10-10).  The first pass deleted only files with a
# byte-identical same-name copy on Drive and KEPT 32 old files whose Drive copy exists only as a gzip snapshot
# (<name>.gz).  Here, for each of those kept files, the Drive gzip is streamed (rclone cat, nothing stored on disk),
# decompressed, and its sha256 compared with the local file's sha256; the local file is deleted ONLY if they are
# equal (identical content).  Any listing/stream/decompression failure or mismatch keeps the file.  Today's file and
# anything modified in the last 120 minutes stay.  Results in $O/content_deleted.tsv and $O/content_kept.tsv.
# Run as: ssh PolyBot 'bash -s' < delete_content_verified_old_files.sh
set -u -o pipefail
O=/home/ubuntu/old_files_cleanup_2026-10-10
TODAY=$(date -u +%Y%m%d)
die() { echo "STOP: $*" >&2; exit 1; }
[ -s $O/kept.tsv ] && [ -s $O/remote.tsv ] || die "first-pass records missing"
[ ! -e $O/content_deleted.tsv ] && [ ! -e $O/content_kept.tsv ] || die "second pass already ran"
df -B1 --output=avail / | tail -1 | tr -d ' ' > $O/free_before_pass2
del=0; delb=0; kept=0; keptb=0; now=$(date +%s)
while IFS=$'\t' read -r f sz why; do
  [ "$why" = "no_identical_copy_on_drive" ] || continue
  keep() { echo -e "$f\t$sz\t$1" >> $O/content_kept.tsv; kept=$((kept+1)); keptb=$((keptb+sz)); }
  [ -f "$f" ] && [ ! -L "$f" ] || { keep "gone_or_not_regular"; continue; }
  b=$(basename "$f"); mt=$(stat -c %Y "$f")
  if [[ "$b" == *"$TODAY"* ]] || [ $(( now - mt )) -lt 7200 ]; then keep "live_or_today"; continue; fi
  [ "$(stat -c %s "$f")" = "$sz" ] || { keep "size_changed_since_pass1"; continue; }
  folders=$(awk -F'\t' -v n="$b.gz" '$3==n {print $2}' $O/remote.tsv | sort -u)
  [ -n "$folders" ] || { keep "no_gz_on_drive"; continue; }
  l=$(nice -n 19 ionice -c3 sha256sum "$f" | cut -c1-64) || { keep "local_hash_failed"; continue; }
  match=""
  while IFS= read -r r; do
    [ -n "$r" ] || continue
    d=$(timeout 1800 rclone cat "drive:$r/$b.gz" < /dev/null | nice -n 19 gzip -dc | sha256sum | cut -c1-64) || continue
    [ "$d" = "$l" ] && { match="$r"; break; }
  done <<< "$folders"
  if [ -n "$match" ]; then
    rm -- "$f" && { echo -e "$f\t$sz\t$l\t$match/$b.gz" >> $O/content_deleted.tsv; del=$((del+1)); delb=$((delb+sz)); } \
      || keep "rm_failed"
  else
    keep "drive_gz_content_differs_or_unreadable"
  fi
done < $O/kept.tsv
df -B1 --output=avail / | tail -1 | tr -d ' ' > $O/free_after_pass2
echo "pass 2: deleted $del files ($(( delb / 1000000 )) MB); kept $kept files ($(( keptb / 1000000 )) MB)"
echo "free before $(( $(cat $O/free_before_pass2) / 1000000 )) MB, after $(( $(cat $O/free_after_pass2) / 1000000 )) MB"
