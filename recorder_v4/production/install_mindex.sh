#!/bin/bash
# The m-index (QMS #166; DESIGN_RESEARCH_READY.md H1 plan r5): installs chunk_mindex.py and chunk_mindex_hourly.sh into
# /home/ubuntu/rv4_quality (both new: neither may exist) and then, last, the ubuntu crontab line
#   47 * * * * /home/ubuntu/rv4_quality/chunk_mindex_hourly.sh >> /home/ubuntu/rv4_quality/chunk_mindex_hourly.log 2>&1
# so cron never starts a half-installed runner.  No existing file is changed; no recorder or worker is touched.
# The lifecycle is the reviewed pattern (QMS #160r2-r5):
#   - its own session (setsid);
#   - an installer lock for the whole run;
#   - an exclusive records directory (mkdir without -p; mv -T with a ns stamp to move a failed run aside);
#   - pinned new files;
#   - the crontab backed up (validated) before it is changed, and checked afterwards (the line exactly once, every
#     other line unchanged);
#   - any failure after a change restores: the created files removed, the crontab reinstalled from its backup and
#     compared; restored.ok only after that check, else RESTORE INCOMPLETE; a stop before any change writes
#     unchanged.ok.
# The workstation first copies the two files and this script into /home/ubuntu/rv4_mindex_incoming/.
# Run as ubuntu: bash /home/ubuntu/rv4_mindex_incoming/install_mindex.sh
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_mindex_incoming; Q=/home/ubuntu/rv4_quality; R=/home/ubuntu/rv4prod_records
L=$R/install_mindex; ILOCK=$R/.install_mindex.lock
LINE='47 * * * * /home/ubuntu/rv4_quality/chunk_mindex_hourly.sh >> /home/ubuntu/rv4_quality/chunk_mindex_hourly.log 2>&1'
SELF=$(readlink -f "$0")
new() { case $1 in
  chunk_mindex.py) echo 85210c365721d593088ef29e2a2291953261aaa1201b52d225d899919a9ed4a2;;
  chunk_mindex_hourly.sh) echo 7e7f83f1ae16d04e0d62f11e3d77686d9e877d227bbc0df111628b3429b75d7d;;
  esac; }
mode() { case $1 in chunk_mindex.py) echo 644;; chunk_mindex_hourly.sh) echo 755;; esac; }
FILES="chunk_mindex.py chunk_mindex_hourly.sh"

restore_once() {
  local ok=1 f
  [ -e $L/mutated ] || { date -u +%FT%TZ > $L/unchanged.ok; return 0; }
  if grep -qx crontab $L/mutated; then
    crontab $L/crontab.before && crontab -l > $L/crontab.after_restore 2>/dev/null \
      && cmp -s $L/crontab.before $L/crontab.after_restore || ok=0
  fi
  for f in $FILES; do
    if grep -qx "$f" $L/mutated; then rm -f $Q/$f; [ ! -e $Q/$f ] || ok=0; fi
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
  if [ -e $L/restored.ok ]; then echo "removed again; the crontab is as before; a rerun may follow" >&2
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
flock -n 8 || { echo "STOP: another install_mindex.sh run holds $ILOCK; nothing changed" >&2; exit 1; }
ts=$(date -u +%Y%m%dT%H%M%S.%NZ)
if [ -e $L ]; then
  { [ -e $L/restored.ok ] || [ -e $L/unchanged.ok ]; } && [ ! -e $L/done ] \
    || { echo "STOP: $L exists and is not a restored or unchanged failed run" >&2; exit 1; }
  mv -T $L $L.failed_$ts || { echo "STOP: cannot move the failed run's records aside" >&2; exit 1; }
fi
mkdir -m 700 $L || { echo "STOP: cannot create $L" >&2; exit 1; }
stop() { echo "STOP: $*" >&2; echo "$*" >> $L/stopped.txt; date -u +%FT%TZ > $L/unchanged.ok; exit 1; }
for f in $FILES; do
  [ "$(sha256sum $I/$f | cut -c1-64)" = "$(new $f)" ] || stop "$f is not the reviewed file"
  [ ! -e $Q/$f ] || stop "$Q/$f already exists"
done
python3 -I -c "import ast, sys; ast.parse(open(sys.argv[1]).read())" $I/chunk_mindex.py || stop "syntax of chunk_mindex.py"
bash -n $I/chunk_mindex_hourly.sh || stop "syntax of chunk_mindex_hourly.sh"
crontab -l > $L/crontab.before 2>/dev/null || stop "cannot read the crontab"
crontab -l > $L/crontab.check 2>/dev/null && cmp -s $L/crontab.before $L/crontab.check || stop "the crontab backup does not verify"
grep -qF "chunk_mindex_hourly.sh" $L/crontab.before && stop "the crontab already names chunk_mindex_hourly.sh"
trap 'die "interrupted by a signal"' INT TERM
for f in $FILES; do                     # the tool first, then the runner, then the crontab line
  echo $f >> $L/mutated || die "record of $f"
  install -m $(mode $f) $I/$f $Q/.$f.new && mv -f $Q/.$f.new $Q/$f \
    && [ "$(sha256sum $Q/$f | cut -c1-64)" = "$(new $f)" ] || die "installing $f"
done
echo crontab >> $L/mutated || die "record of the crontab"
{ cat $L/crontab.before; echo "$LINE"; } > $L/crontab.new && crontab $L/crontab.new || die "installing the crontab"
crontab -l > $L/crontab.after 2>/dev/null && cmp -s $L/crontab.new $L/crontab.after \
  && [ "$(grep -cxF "$LINE" $L/crontab.after)" = 1 ] || die "the crontab does not verify"
date -u +%FT%TZ > $L/done
echo "the m-index installed: $FILES and the crontab line; records in $L"
exit 0
