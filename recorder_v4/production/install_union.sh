#!/bin/bash
# The union producer (QMS #173r2; DESIGN_RESEARCH_READY.md H1 step 5): installs union_windows.py and
# union_windows_hourly.sh into /home/ubuntu/rv4_quality (both new: neither may exist), a symlink session_boot.py ->
# /usr/local/lib/rv4prod/session_boot.py (the installed, reviewed attribution rule it imports; pinned by sha256), and
# then, last, the ubuntu crontab line
#   27,57 * * * * /home/ubuntu/rv4_quality/union_windows_hourly.sh >> /home/ubuntu/rv4_quality/union_windows_hourly.log 2>&1
# so cron never starts a half-installed runner.  No existing file is changed; no recorder or worker is touched.
# The lifecycle is the reviewed pattern of install_mindex.sh (QMS #160r2-r5, #166r2):
#   - its own session (setsid);
#   - an installer lock for the whole run;
#   - an exclusive records directory (mkdir without -p; mv -T with a ns stamp to move a failed run aside);
#   - pinned new files and the pinned symlink target;
#   - the crontab backed up (validated) before it is changed, and checked afterwards (the line exactly once, every
#     other line unchanged);
#   - any failure after a change restores: the created files and the symlink removed, the crontab reinstalled from its
#     backup and compared; restored.ok only after that check, else RESTORE INCOMPLETE; a stop before any change
#     writes unchanged.ok.
# The workstation first copies the two files and this script into /home/ubuntu/rv4_union_incoming/.
# Run as ubuntu: bash /home/ubuntu/rv4_union_incoming/install_union.sh
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_union_incoming; Q=/home/ubuntu/rv4_quality; R=/home/ubuntu/rv4prod_records
L=$R/install_union; ILOCK=$R/.install_union.lock
LINE='27,57 * * * * /home/ubuntu/rv4_quality/union_windows_hourly.sh >> /home/ubuntu/rv4_quality/union_windows_hourly.log 2>&1'
SB_TARGET=/usr/local/lib/rv4prod/session_boot.py
SB_SHA=e3be343b560f0c7015a48b9daccd660f70d6fa37f95ae40bff7922323bccdb81
SELF=$(readlink -f "$0")
new() { case $1 in
  union_windows.py) echo 880c8272d53690b029968d25a8d4401e380a7ffd83c936838d5ee091fb26cb3f;;
  union_windows_hourly.sh) echo 31dd2f827c960b50279e1798877aefcc0974b0d78ed0c24774de79e60e1c1f57;;
  esac; }
mode() { case $1 in union_windows.py) echo 644;; union_windows_hourly.sh) echo 755;; esac; }
FILES="union_windows.py union_windows_hourly.sh"

restore_once() {
  local ok=1 f
  [ -e $L/mutated ] || { date -u +%FT%TZ > $L/unchanged.ok; return 0; }
  if grep -qx crontab $L/mutated; then
    crontab $L/crontab.before && crontab -l > $L/crontab.after_restore 2>/dev/null \
      && cmp -s $L/crontab.before $L/crontab.after_restore || ok=0
  fi
  for f in $FILES session_boot.py; do
    if grep -qx "$f" $L/mutated; then rm -f $Q/$f; [ ! -e $Q/$f ] && [ ! -L $Q/$f ] || ok=0; fi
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
flock -n 8 || { echo "STOP: another install_union.sh run holds $ILOCK; nothing changed" >&2; exit 1; }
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
[ ! -e $Q/session_boot.py ] && [ ! -L $Q/session_boot.py ] || stop "$Q/session_boot.py already exists"
[ "$(sha256sum $SB_TARGET | cut -c1-64)" = "$SB_SHA" ] || stop "$SB_TARGET is not the reviewed session_boot.py"
for f in chunk_mindex.py; do [ -f $Q/$f ] || stop "$Q/$f (imported) is not installed"; done
python3 -I -c "import ast, sys; ast.parse(open(sys.argv[1]).read())" $I/union_windows.py || stop "syntax of union_windows.py"
bash -n $I/union_windows_hourly.sh || stop "syntax of union_windows_hourly.sh"
crontab -l > $L/crontab.before 2>/dev/null || stop "cannot read the crontab"
crontab -l > $L/crontab.check 2>/dev/null && cmp -s $L/crontab.before $L/crontab.check || stop "the crontab backup does not verify"
grep -qF "union_windows_hourly.sh" $L/crontab.before && stop "the crontab already names union_windows_hourly.sh"
trap 'die "interrupted by a signal"' INT TERM
echo session_boot.py >> $L/mutated || die "record of session_boot.py"
ln -s $SB_TARGET $Q/session_boot.py && [ "$(readlink $Q/session_boot.py)" = "$SB_TARGET" ] \
  && [ "$(sha256sum $Q/session_boot.py | cut -c1-64)" = "$SB_SHA" ] || die "linking session_boot.py"
for f in $FILES; do                     # the tool first, then the runner, then the crontab line
  echo $f >> $L/mutated || die "record of $f"
  install -m $(mode $f) $I/$f $Q/.$f.new && mv -f $Q/.$f.new $Q/$f \
    && [ "$(sha256sum $Q/$f | cut -c1-64)" = "$(new $f)" ] || die "installing $f"
done
( cd /tmp && python3 -I -c "import sys; sys.path.insert(0, '$Q'); sys.argv = ['x']; import union_windows" ) \
  || die "union_windows.py does not import with its helpers"
echo crontab >> $L/mutated || die "record of the crontab"
{ cat $L/crontab.before; echo "$LINE"; } > $L/crontab.new && crontab $L/crontab.new || die "installing the crontab"
crontab -l > $L/crontab.after 2>/dev/null && cmp -s $L/crontab.new $L/crontab.after \
  && [ "$(grep -cxF "$LINE" $L/crontab.after)" = 1 ] || die "the crontab does not verify"
date -u +%FT%TZ > $L/done
echo "the union producer installed: $FILES, the session_boot.py link and the crontab line; records in $L"
exit 0
