#!/bin/bash
# Operator instruction 2026-10-10: "Delete the old files please" -- the old local capture files that already have a
# byte-identical copy on Google Drive.  For each regular file directly in the three folders below, the local md5 is
# computed immediately before deletion and the file is deleted ONLY if a Drive file of the SAME NAME in one of the
# listed Drive folders has the SAME md5 (Drive's stored hash via rclone md5sum; nothing is downloaded).  Files without
# such a copy, files named with today's UTC date and files modified in the last 120 minutes are KEPT.  Every deleted
# file is recorded (path, bytes, md5, Drive folder) in $O/deleted.tsv, every kept file in $O/kept.tsv.
# Nothing else on the box is touched (no recorder_v4, raw_v4, Phase-A, V3-6 or /srv data).
# Run as: ssh PolyBot 'bash -s' < delete_verified_old_files.sh
set -u -o pipefail
O=/home/ubuntu/old_files_cleanup_2026-10-10
DIRS="/var/lib/polybot_recorder/raw /var/lib/polybot_recorder/trades_raw /var/lib/polybot_recorder/trades_repair"
REMOTES=("Task 7 GM Data" "recorder_v2_raw" "trades_raw" "trades_repair" "polymarket-data")
TODAY=$(date -u +%Y%m%d)
die() { echo "STOP: $*" >&2; exit 1; }
[ ! -e $O ] || die "$O exists (run once)"
mkdir -m 700 $O || die "output directory"
: > $O/remote.tsv
for r in "${REMOTES[@]}"; do
  timeout 600 rclone md5sum "drive:$r" > $O/list.tmp 2> /dev/null; rc=$?
  echo -e "$r\t$rc\t$(wc -l < $O/list.tmp)" >> $O/remote_listing_status.tsv
  awk -v r="$r" 'BEGIN{OFS="\t"} NF>=2 {h=$1; sub(/^[0-9a-f]+  /, ""); print h, r, $0}' $O/list.tmp >> $O/remote.tsv
done
rm -f $O/list.tmp
[ -s $O/remote.tsv ] || die "no Drive listing -- nothing deleted"
echo "Drive listing: $(wc -l < $O/remote.tsv) entries"; cat $O/remote_listing_status.tsv
df -B1 --output=avail / | tail -1 | tr -d ' ' > $O/free_before
del=0; delb=0; kept=0; keptb=0
now=$(date +%s)
for d in $DIRS; do
  for f in "$d"/*; do
    [ -f "$f" ] && [ ! -L "$f" ] || continue
    b=$(basename "$f"); sz=$(stat -c %s "$f"); mt=$(stat -c %Y "$f")
    if [[ "$b" == *"$TODAY"* ]] || [ $(( now - mt )) -lt 7200 ]; then
      echo -e "$f\t$sz\tlive_or_today" >> $O/kept.tsv; kept=$((kept+1)); keptb=$((keptb+sz)); continue
    fi
    l5=$(nice -n 19 ionice -c3 md5sum "$f" | cut -c1-32) || { echo -e "$f\t$sz\tlocal_md5_failed" >> $O/kept.tsv; kept=$((kept+1)); keptb=$((keptb+sz)); continue; }
    where=$(awk -F'\t' -v n="$b" -v h="$l5" '$3==n && $1==h {print $2}' $O/remote.tsv | sort -u | paste -sd'|')
    if [ -n "$where" ]; then
      rm -- "$f" && { echo -e "$f\t$sz\t$l5\t$where" >> $O/deleted.tsv; del=$((del+1)); delb=$((delb+sz)); } \
        || { echo -e "$f\t$sz\trm_failed" >> $O/kept.tsv; kept=$((kept+1)); keptb=$((keptb+sz)); }
    else
      echo -e "$f\t$sz\tno_identical_copy_on_drive" >> $O/kept.tsv; kept=$((kept+1)); keptb=$((keptb+sz))
    fi
  done
done
df -B1 --output=avail / | tail -1 | tr -d ' ' > $O/free_after
echo "deleted $del files ($(( delb / 1000000 )) MB); kept $kept files ($(( keptb / 1000000 )) MB)"
echo "free before $(( $(cat $O/free_before) / 1000000 )) MB, after $(( $(cat $O/free_after) / 1000000 )) MB"
echo "records: $O/deleted.tsv, $O/kept.tsv"
