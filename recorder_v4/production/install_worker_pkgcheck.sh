#!/bin/bash
# The validation worker's package check (QMS #160r2; DESIGN_QUALITY_OPS.md A18 results): replaces segments_hourly.sh in
# /home/ubuntu/rv4_quality with the version that refuses a batch while the package copy (/home/ubuntu/rv4_7b) does not
# match its manifest.  It goes in BEFORE install_pkg_lean.sh, whose preflight requires it.
# One file is replaced atomically (rename), so the worker's script is always either the old or the new one.  The
# lifecycle is the #160r2 pattern:
#   - its own session (setsid);
#   - the installer lock $R/.install_worker_pkgcheck.lock for the whole run;
#   - an exclusive records directory;
#   - pinned old and new file;
#   - a supervisor holds the worker's heavy lock (no batch meanwhile) until done or a verified restore (3 attempts);
#   - the session re-takes the lock if the supervisor died, and never undoes a completed install;
#   - RESTORE INCOMPLETE keeps the records; "bash install_worker_pkgcheck.sh --rescue" recovers.
#   - A stop before any change writes unchanged.ok; restored.ok only follows a verified restore.
# Worker invocations that started from the old script before the rename keep running the old code.  The package
# installer drains them (QMS #160r2 RC1) before it changes anything.
# The workstation first copies segments_hourly.sh and this script into /home/ubuntu/rv4_worker_pkgcheck_incoming/.
# Run as: bash /home/ubuntu/rv4_worker_pkgcheck_incoming/install_worker_pkgcheck.sh
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_worker_pkgcheck_incoming; Q=/home/ubuntu/rv4_quality; R=/home/ubuntu/rv4prod_records
L=$R/install_worker_pkgcheck; ILOCK=$R/.install_worker_pkgcheck.lock; HEAVY=$Q/.heavy.lock
F=segments_hourly.sh
OLD=3363e1ee23cd7cb95f0775518671f4ef01aeb8a68203a4701068db5bfa02b09b
NEW=b0b11474f45f071496b0cac3b3dbec8b72b7c2844bfb449bd7ad1646f7f1bed4
SELF=$(readlink -f "$0")

restore_once() {
  [ -e $L/mutated ] || { date -u +%FT%TZ > $L/unchanged.ok; return 0; }   # nothing was changed: no restore to claim
  if [ -e $L/mutated ]; then
    cp -p $L/$F.before $Q/.$F.restore && mv -f $Q/.$F.restore $Q/$F || return 1
    [ "$(sha256sum $Q/$F | cut -c1-64)" = "$OLD" ] || return 1
  fi
  date -u +%FT%TZ > $L/restored.ok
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
  if [ -e $L/restored.ok ]; then echo "the old worker is back; a rerun may follow" >&2
  elif [ -e $L/unchanged.ok ]; then echo "nothing was changed; a rerun may follow" >&2
  else echo "RESTORE INCOMPLETE: see $L" >&2; fi
  exit 1
}
preflight() {
  [ "$(sha256sum $I/$F | cut -c1-64)" = "$NEW" ] || { echo "$F is not the reviewed file"; return 1; }
  [ "$(sha256sum $Q/$F | cut -c1-64)" = "$OLD" ] || { echo "the installed $F is not the expected version"; return 1; }
  bash -n $I/$F || { echo "syntax"; return 1; }
}
locks() { flock -w 3600 $HEAVY bash "$SELF" "$@"; }   # the descriptor is inherited by the supervisor and its child

case "${1:-}" in
  "") exec setsid -w bash "$SELF" --session ;;
  --session) ;;
  --rescue) exec setsid -w bash "$SELF" --rescue-session ;;
  --rescue-session)
    trap '' HUP PIPE
    exec 8>>$ILOCK || exit 1
    flock -n 8 || { echo "STOP: another install_worker_pkgcheck.sh run holds $ILOCK" >&2; exit 1; }
    [ -e $L/mutated ] || { echo "STOP: no recorded change in $L to recover" >&2; exit 1; }
    locks --recover
    [ -e $L/done ] && { echo "the install had completed; nothing restored"; exit 0; }
    [ -e $L/restored.ok ] && { echo "the old worker is back (verified)"; exit 0; }
    echo "RESTORE INCOMPLETE: see $L" >&2; exit 1 ;;
  --recover)
    [ -e $L/done ] && exit 0
    [ -e $L/restored.ok ] && exit 0
    restore && exit 0; exit 1 ;;
  --supervise)
    trap '' INT TERM HUP PIPE
    bash "$SELF" --locked
    rc=$?
    [ -e $L/done ] && exit 0
    if [ -e $L/mutated ] && [ ! -e $L/restored.ok ]; then
      echo "the locked phase ended after a change without a verified restore (exit $rc); restoring under the same lock" \
        >> $L/stopped.txt
      restore || echo "every restore attempt under the supervisor failed" >> $L/stopped.txt
    fi
    exit 1 ;;
  --locked)
    if ! why=$(preflight); then
      echo "STOP: $why (re-checked inside the lock); nothing changed" >&2
      echo "$why (inside the lock)" >> $L/stopped.txt; date -u +%FT%TZ > $L/unchanged.ok; exit 1
    fi
    trap '[ -e $L/done ] || [ -e $L/stopped.txt ] || die "unexpected exit"' EXIT
    cp -p $Q/$F $L/$F.tmp && cmp -s $Q/$F $L/$F.tmp && mv $L/$F.tmp $L/$F.before || die "backup of $F"
    echo $F >> $L/mutated || die "record of $F"
    install -m 755 $I/$F $Q/.$F.new && mv -f $Q/.$F.new $Q/$F || die "installing $F"
    [ "$(sha256sum $Q/$F | cut -c1-64)" = "$NEW" ] && bash -n $Q/$F || die "the installed $F does not verify"
    date -u +%FT%TZ > $L/done
    exit 0 ;;
  *) echo "usage: bash $0 [--rescue]" >&2; exit 2 ;;
esac

# --session
trap '' HUP PIPE
exec 8>>$ILOCK || { echo "STOP: cannot open $ILOCK; nothing changed" >&2; exit 1; }
flock -n 8 || { echo "STOP: another install_worker_pkgcheck.sh run holds $ILOCK; nothing changed" >&2; exit 1; }
ts=$(date -u +%Y%m%dT%H%M%S.%NZ)
if [ -e $L ]; then
  { [ -e $L/restored.ok ] || [ -e $L/unchanged.ok ]; } && [ ! -e $L/done ] \
  || { echo "STOP: $L exists and is not a restored or unchanged failed run" >&2; exit 1; }
  mv -T $L $L.failed_$ts || { echo "STOP: cannot move the failed run's records aside" >&2; exit 1; }
fi
mkdir -m 700 $L || { echo "STOP: cannot create $L" >&2; exit 1; }
stop() { echo "STOP: $*" >&2; echo "$*" >> $L/stopped.txt; date -u +%FT%TZ > $L/unchanged.ok; exit 1; }   # nothing changed
why=$(preflight) || stop "$why"
locks --supervise
rc=$?
if [ ! -e $L/done ] && [ -e $L/mutated ] && [ ! -e $L/restored.ok ]; then
  echo "the supervised phase ended without done or a verified restore (exit $rc); recovering under the lock again" \
    >> $L/stopped.txt
  locks --recover
fi
[ -e $L/done ] && { echo "the worker's package check installed into $Q/$F; records in $L"; exit 0; }
{ [ -e $L/restored.ok ] || [ -e $L/unchanged.ok ]; } && [ -e $L/stopped.txt ] && exit 1
if [ -e $L/mutated ]; then
  echo "RESTORE INCOMPLETE (or the lock was not obtained for it): see $L; then 'bash $SELF --rescue'" >&2
  exit 1
fi
[ -e $L/stopped.txt ] && exit 1
echo "STOP: the locked phase did not run or changed nothing (exit $rc); nothing changed" >&2
echo "locked phase without a change (exit $rc)" >> $L/stopped.txt; date -u +%FT%TZ > $L/unchanged.ok
exit 1
