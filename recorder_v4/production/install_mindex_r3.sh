#!/bin/bash
# The m-index backfill update (QMS #170; design #169 r1): replaces the installed chunk_mindex.py (#166r2) and
# chunk_mindex_hourly.sh (#168), both pinned, by the reviewed ones.  The crontab is not changed; it must hold the #168
# line (17,47).  No recorder or worker is touched.  The lifecycle is the reviewed pattern (#160r5, #166, #168): its own
# session; an installer lock; an exclusive records directory; pinned old and new files; the m-index runner's own lock
# held throughout (a run in progress is waited for, at most WAIT s, else nothing is changed); backups of both files,
# verified; any failure after a change restores both (restored.ok only after the comparison, else RESTORE
# INCOMPLETE); a stop before any change writes unchanged.ok.
# The workstation first copies the two new files and this script into /home/ubuntu/rv4_mindex_incoming/.
# Run as ubuntu: bash /home/ubuntu/rv4_mindex_incoming/install_mindex_r3.sh
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_mindex_incoming; Q=/home/ubuntu/rv4_quality; R=/home/ubuntu/rv4prod_records
L=$R/install_mindex_r3; ILOCK=$R/.install_mindex_r3.lock; WAIT=1200
FILES="chunk_mindex.py chunk_mindex_hourly.sh"
old() { case $1 in
  chunk_mindex.py) echo 85210c365721d593088ef29e2a2291953261aaa1201b52d225d899919a9ed4a2;;
  chunk_mindex_hourly.sh) echo 5318121de267c0ac6440d9541be4f641b89ca422a82b8d7ea11eb16000067811;;
  esac; }
new() { case $1 in
  chunk_mindex.py) echo d5c9b0b024fa39c3618ed0c41c4342b5e4c6eea53e558b29079e507aa6ae625c;;
  chunk_mindex_hourly.sh) echo 7a55b4704209db5b19d1ecd0644a2d8af063a4e1d9d50299d1f8978d10f8b1e4;;
  esac; }
mode() { case $1 in chunk_mindex.py) echo 644;; chunk_mindex_hourly.sh) echo 755;; esac; }
CRONLINE='17,47 * * * * /home/ubuntu/rv4_quality/chunk_mindex_hourly.sh >> /home/ubuntu/rv4_quality/chunk_mindex_hourly.log 2>&1'
SELF=$(readlink -f "$0")
sha() { sha256sum "$1" 2>/dev/null | cut -c1-64; }

restore_once() {
  local ok=1 f
  [ -e $L/mutated ] || { date -u +%FT%TZ > $L/unchanged.ok; return 0; }
  for f in $FILES; do
    if grep -qx "$f" $L/mutated; then
      install -m $(mode $f) $L/$f.old $Q/.$f.restore && mv -f $Q/.$f.restore $Q/$f && [ "$(sha $Q/$f)" = "$(old $f)" ] \
        || ok=0
    fi
  done
  [ $ok = 1 ] && date -u +%FT%TZ > $L/restored.ok
}
restore() {
  local k
  for k in 1 2 3; do
    restore_once && return 0
    echo "restore attempt $k failed" >> $L/stopped.txt; [ $k = 3 ] || sleep 2
  done
  return 1
}
die() {
  echo "STOP: $*" >&2; echo "$*" >> $L/stopped.txt
  restore || true
  if [ -e $L/restored.ok ]; then echo "restored; both files are as before; a rerun may follow" >&2
  elif [ -e $L/unchanged.ok ]; then echo "nothing was changed; a rerun may follow" >&2
  else echo "RESTORE INCOMPLETE: see $L" >&2; fi
  exit 1
}

case "${1:-}" in
  "") exec setsid -w bash "$SELF" --session ;;
  --session) ;;
  *) echo "usage: bash $0" >&2; exit 2 ;;
esac
trap '' HUP PIPE
exec 8>>$ILOCK || { echo "STOP: cannot open $ILOCK; nothing changed" >&2; exit 1; }
flock -n 8 || { echo "STOP: another install_mindex_r3.sh run holds $ILOCK; nothing changed" >&2; exit 1; }
ts=$(date -u +%Y%m%dT%H%M%S.%NZ)
if [ -e $L ]; then
  { [ -e $L/restored.ok ] || [ -e $L/unchanged.ok ]; } && [ ! -e $L/done ] \
    || { echo "STOP: $L exists and is not a restored or unchanged failed run" >&2; exit 1; }
  mv -T $L $L.failed_$ts || { echo "STOP: cannot move the failed run's records aside" >&2; exit 1; }
fi
mkdir -m 700 $L || { echo "STOP: cannot create $L" >&2; exit 1; }
stop() { echo "STOP: $*" >&2; echo "$*" >> $L/stopped.txt; date -u +%FT%TZ > $L/unchanged.ok; exit 1; }
for f in $FILES; do
  [ "$(sha $I/$f)" = "$(new $f)" ] || stop "$I/$f is not the reviewed file"
done
python3 -I -c "import ast, sys; ast.parse(open(sys.argv[1]).read())" $I/chunk_mindex.py || stop "syntax of chunk_mindex.py"
bash -n $I/chunk_mindex_hourly.sh || stop "syntax of chunk_mindex_hourly.sh"
[ "$(crontab -l 2>/dev/null | grep -cxF "$CRONLINE")" = 1 ] || stop "the crontab does not hold the #168 line exactly once"
exec 7> $Q/.chunk_mindex.lock || stop "cannot open the m-index runner lock"
flock -w $WAIT 7 || stop "an m-index run held its lock for $WAIT s"
for f in $FILES; do
  [ "$(sha $Q/$f)" = "$(old $f)" ] || stop "the installed $f is not the expected (#166r2 / #168) file"
  cp -p $Q/$f $L/$f.old && [ "$(sha $L/$f.old)" = "$(old $f)" ] || stop "the backup of $f does not verify"
done
trap 'die "interrupted by a signal"' INT TERM
for f in $FILES; do                     # the tool first, then the runner that calls it with the new arguments
  echo $f >> $L/mutated || die "record of $f"
  install -m $(mode $f) $I/$f $Q/.$f.new && mv -f $Q/.$f.new $Q/$f && [ "$(sha $Q/$f)" = "$(new $f)" ] \
    || die "installing $f"
done
[ "$(crontab -l 2>/dev/null | grep -cxF "$CRONLINE")" = 1 ] || die "the crontab changed during the install"
date -u +%FT%TZ > $L/done
echo "the m-index backfill update installed: $FILES; the crontab unchanged; records in $L"
exit 0
