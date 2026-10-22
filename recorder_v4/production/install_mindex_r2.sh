#!/bin/bash
# The m-index throughput update (QMS #168): replaces the installed /home/ubuntu/rv4_quality/chunk_mindex_hourly.sh
# (#166r2, pinned) by the reviewed one (the batch at one core, MAX 120) and the crontab line
#   47 * * * * <runner> >> <log> 2>&1   by   17,47 * * * * <runner> >> <log> 2>&1
# chunk_mindex.py is unchanged.  No recorder or worker is touched.  The lifecycle is the reviewed pattern (#160r5,
# #166): its own session; an installer lock; an exclusive records directory; pinned old and new files; the m-index
# runner's own lock held throughout (a run in progress is waited for, at most WAIT s, else nothing is changed; cron
# runs meanwhile skip); backups of the runner and the crontab, verified; any failure after a change restores both
# (restored.ok only after the comparison, else RESTORE INCOMPLETE); a stop before any change writes unchanged.ok.
# The workstation first copies the new runner and this script into /home/ubuntu/rv4_mindex_incoming/.
# Run as ubuntu: bash /home/ubuntu/rv4_mindex_incoming/install_mindex_r2.sh
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_mindex_incoming; Q=/home/ubuntu/rv4_quality; R=/home/ubuntu/rv4prod_records
L=$R/install_mindex_r2; ILOCK=$R/.install_mindex_r2.lock; F=chunk_mindex_hourly.sh; WAIT=1200
OLD=7e7f83f1ae16d04e0d62f11e3d77686d9e877d227bbc0df111628b3429b75d7d
NEW=5318121de267c0ac6440d9541be4f641b89ca422a82b8d7ea11eb16000067811
TAIL='/home/ubuntu/rv4_quality/chunk_mindex_hourly.sh >> /home/ubuntu/rv4_quality/chunk_mindex_hourly.log 2>&1'
OLDLINE="47 * * * * $TAIL"; NEWLINE="17,47 * * * * $TAIL"
SELF=$(readlink -f "$0")
sha() { sha256sum "$1" 2>/dev/null | cut -c1-64; }

restore_once() {
  local ok=1
  [ -e $L/mutated ] || { date -u +%FT%TZ > $L/unchanged.ok; return 0; }
  if grep -qx crontab $L/mutated; then
    crontab $L/crontab.before && crontab -l > $L/crontab.after_restore 2>/dev/null \
      && cmp -s $L/crontab.before $L/crontab.after_restore || ok=0
  fi
  if grep -qx runner $L/mutated; then
    install -m 755 $L/$F.old $Q/.$F.restore && mv -f $Q/.$F.restore $Q/$F && [ "$(sha $Q/$F)" = $OLD ] || ok=0
  fi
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
  if [ -e $L/restored.ok ]; then echo "restored; the runner and the crontab are as before; a rerun may follow" >&2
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
flock -n 8 || { echo "STOP: another install_mindex_r2.sh run holds $ILOCK; nothing changed" >&2; exit 1; }
ts=$(date -u +%Y%m%dT%H%M%S.%NZ)
if [ -e $L ]; then
  { [ -e $L/restored.ok ] || [ -e $L/unchanged.ok ]; } && [ ! -e $L/done ] \
    || { echo "STOP: $L exists and is not a restored or unchanged failed run" >&2; exit 1; }
  mv -T $L $L.failed_$ts || { echo "STOP: cannot move the failed run's records aside" >&2; exit 1; }
fi
mkdir -m 700 $L || { echo "STOP: cannot create $L" >&2; exit 1; }
stop() { echo "STOP: $*" >&2; echo "$*" >> $L/stopped.txt; date -u +%FT%TZ > $L/unchanged.ok; exit 1; }
[ "$(sha $I/$F)" = $NEW ] || stop "$I/$F is not the reviewed file"
bash -n $I/$F || stop "syntax of $I/$F"
exec 7> $Q/.chunk_mindex.lock || stop "cannot open the m-index runner lock"
flock -w $WAIT 7 || stop "an m-index run held its lock for $WAIT s"
[ "$(sha $Q/$F)" = $OLD ] || stop "the installed $F is not the #166r2 file"
cp -p $Q/$F $L/$F.old && [ "$(sha $L/$F.old)" = $OLD ] || stop "the runner backup does not verify"
crontab -l > $L/crontab.before 2>/dev/null || stop "cannot read the crontab"
crontab -l > $L/crontab.check 2>/dev/null && cmp -s $L/crontab.before $L/crontab.check || stop "the crontab backup does not verify"
[ "$(grep -cxF "$OLDLINE" $L/crontab.before)" = 1 ] || stop "the crontab does not hold the #166r2 line exactly once"
grep -qF "$NEWLINE" $L/crontab.before && stop "the crontab already holds the new line"
trap 'die "interrupted by a signal"' INT TERM
echo runner >> $L/mutated || die "record of the runner"
install -m 755 $I/$F $Q/.$F.new && mv -f $Q/.$F.new $Q/$F && [ "$(sha $Q/$F)" = $NEW ] || die "installing $F"
echo crontab >> $L/mutated || die "record of the crontab"
awk -v o="$OLDLINE" -v n="$NEWLINE" '$0 == o { print n; next } { print }' $L/crontab.before > $L/crontab.new \
  && crontab $L/crontab.new || die "installing the crontab"
crontab -l > $L/crontab.after 2>/dev/null && cmp -s $L/crontab.new $L/crontab.after \
  && [ "$(grep -cxF "$NEWLINE" $L/crontab.after)" = 1 ] && ! grep -qxF "$OLDLINE" $L/crontab.after \
  && [ "$(wc -l < $L/crontab.after)" = "$(wc -l < $L/crontab.before)" ] || die "the crontab does not verify"
date -u +%FT%TZ > $L/done
echo "the m-index update installed: $F (one-core batch, MAX 120) and cron 17,47; records in $L"
exit 0
