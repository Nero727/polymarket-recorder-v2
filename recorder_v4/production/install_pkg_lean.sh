#!/bin/bash
# The lean loss_intervals into the aux/quality package copy (QMS #159/#160/#160r1; DESIGN_QUALITY_OPS.md A18): replaces
# raw_replay.py, test_recorder_v4.py and SHA256SUMS in /home/ubuntu/rv4_7b.  The aux recorder (which runs from this
# copy) does not import raw_replay, so it is not restarted; the main recorder (/home/ubuntu/rv4) is not touched.
#   - The whole run is in its own session (setsid: no terminal signal reaches it).  It owns the installer lock
#     $R/.install_pkg_lean.lock for its whole lifecycle, and it creates its records directory exclusively
#     (QMS #160 R2).
#   - Pinned old and new files; the copy must match its current manifest first (sha256sum -c).
#   - A supervisor takes the aux watch's lock AND the worker's heavy lock once, and holds them until the change is
#     done or restored and verified (QMS #160 R1).  It runs the locked phase as a child.  Whenever a change was
#     recorded without done or a verified restore (the child killed, or die() killed inside its restore), the
#     supervisor restores and verifies the old manifest itself, under the same locks.  INT, TERM, HUP and PIPE are
#     ignored from the supervisor down, so only SIGKILL ends the locked phase early.
#   - Inside the locks, the locked phase:
#       - checks the pins and the manifest again;
#       - backs up the three files (each backup validated);
#       - replaces them atomically;
#       - verifies the new manifest and the import.
#   - If the supervisor itself is SIGKILLed, its locks are released.  The session then takes both locks again and
#     restores, or reports RESTORE INCOMPLETE.  Only in that case can a job waiting on a lock see a partly replaced
#     package.
# The modes --supervise, --locked and --recover are internal.
# The workstation first copies the three files and this script into /home/ubuntu/rv4_pkg_lean_incoming/.
# Run as: bash /home/ubuntu/rv4_pkg_lean_incoming/install_pkg_lean.sh
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_pkg_lean_incoming; P=/home/ubuntu/rv4_7b; Q=/home/ubuntu/rv4_quality; R=/home/ubuntu/rv4prod_records
L=$R/install_pkg_lean; ILOCK=$R/.install_pkg_lean.lock; AUXLOCK=/var/lib/rv4_auxwatch/.lock; HEAVY=$Q/.heavy.lock
FILES="raw_replay.py test_recorder_v4.py SHA256SUMS"
SELF=$(readlink -f "$0")
old() { case $1 in
  raw_replay.py) echo b2f67714bfef12b193e4be9bc7a420f65b33f8a0c62b18672ba0b1e0906972fc;;
  test_recorder_v4.py) echo 1e4c2c624d87e024a330bc5f945910e27d368c2f5e476cf9de3e1abcb0faa90c;;
  SHA256SUMS) echo 40d08117c02815ba0817358fb7c3a06ce99d711ec4fd00ed953f534563762b9a;;
  esac; }
new() { case $1 in
  raw_replay.py) echo 3c2aa9d58dd531cebead3d1db83d3e230bc194f119fc0cabf67c2e944b8ef284;;
  test_recorder_v4.py) echo 07cd939575d7063231e7ce14290f1b205f876d2cd69e3b8159308ccccbf080db;;
  SHA256SUMS) echo 567e8c36d894cf81e821c2594a9aeb395b11ffdcfd81fddc51fcfe83c82c86d1;;
  esac; }

restore() {
  local ok=1 f
  if [ -e $L/mutated ]; then
    for f in $(tac $L/mutated); do
      cp -p $L/$f.before $P/.$f.restore && mv -f $P/.$f.restore $P/$f || ok=0
    done
    for f in $FILES; do [ "$(sha256sum $P/$f | cut -c1-64)" = "$(old $f)" ] || ok=0; done
    (cd $P && sha256sum -c --quiet SHA256SUMS) || ok=0
  fi
  [ $ok = 1 ] && date -u +%FT%TZ > $L/restored.ok
}
die() {
  echo "STOP: $*" >&2; echo "$*" >> $L/stopped.txt
  restore || true
  [ -e $L/restored.ok ] && echo "the old package files are back; a rerun may follow" >&2 || echo "RESTORE INCOMPLETE: see $L" >&2
  exit 1
}
preflight() {
  local f
  for f in $FILES; do
    [ "$(sha256sum $I/$f | cut -c1-64)" = "$(new $f)" ] || { echo "$f is not the reviewed file"; return 1; }
    [ "$(sha256sum $P/$f | cut -c1-64)" = "$(old $f)" ] || { echo "the installed $f is not the expected version"; return 1; }
  done
  (cd $P && sha256sum -c --quiet SHA256SUMS) || { echo "the package copy does not match its manifest"; return 1; }
  python3 -I -c "import ast, sys; ast.parse(open(sys.argv[1]).read())" $I/raw_replay.py || { echo "syntax"; return 1; }
}
locks() { sudo -n flock -w 600 $AUXLOCK sudo -n -u ubuntu flock -w 3600 $HEAVY bash "$SELF" "$@"; }

case "${1:-}" in
  "") exec setsid -w bash "$SELF" --session ;;
  --session) ;;
  --recover) restore && exit 0; exit 1 ;;
  --supervise)                               # both locks are held from here until this returns (QMS #160 R1)
    trap '' INT TERM HUP PIPE
    bash "$SELF" --locked
    rc=$?
    [ -e $L/done ] && exit 0
    if [ -e $L/mutated ] && [ ! -e $L/restored.ok ]; then
      echo "the locked phase ended after a change without a verified restore (exit $rc); restored under the same locks" \
        >> $L/stopped.txt
      restore || true
    fi
    exit 1 ;;
  --locked)
    if ! why=$(preflight); then
      echo "STOP: $why (re-checked inside the locks); nothing changed" >&2
      echo "$why (inside the locks)" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok; exit 1
    fi
    trap '[ -e $L/done ] || [ -e $L/stopped.txt ] || die "unexpected exit"' EXIT
    for f in $FILES; do
      cp -p $P/$f $L/$f.tmp && cmp -s $P/$f $L/$f.tmp && mv $L/$f.tmp $L/$f.before || die "backup of $f"
      echo $f >> $L/mutated || die "record of $f"
      install -m 644 $I/$f $P/.$f.new && mv -f $P/.$f.new $P/$f && cmp -s $I/$f $P/$f || die "installing $f"
    done
    (cd $P && sha256sum -c --quiet SHA256SUMS) || die "the new package does not match its manifest"
    python3 -I -c "import sys; sys.path.insert(0, sys.argv[1]); import raw_replay as rr; assert hasattr(rr, 'ordinal_gaps')" $P \
      || die "the new raw_replay.py does not import"
    date -u +%FT%TZ > $L/done
    exit 0 ;;
  *) echo "usage: bash $0" >&2; exit 2 ;;
esac

# --session: the whole lifecycle, in its own session, under the installer lock (QMS #160 R2)
trap '' HUP PIPE
exec 8>>$ILOCK || { echo "STOP: cannot open $ILOCK; nothing changed" >&2; exit 1; }
flock -n 8 || { echo "STOP: another install_pkg_lean.sh run holds $ILOCK; nothing changed" >&2; exit 1; }
ts=$(date -u +%Y%m%dT%H%M%SZ)
if [ -e $L ]; then
  [ -e $L/restored.ok ] && [ ! -e $L/done ] || { echo "STOP: $L exists and is not a restored failed run" >&2; exit 1; }
  mv $L $L.failed_$ts || { echo "STOP: cannot move the failed run's records aside" >&2; exit 1; }
fi
mkdir -m 700 $L || { echo "STOP: cannot create $L" >&2; exit 1; }
stop() { echo "STOP: $*" >&2; echo "$*" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok; exit 1; }   # nothing changed
why=$(preflight) || stop "$why"
locks --supervise
rc=$?
[ -e $L/done ] && { echo "the lean loss_intervals installed into $P; records in $L"; exit 0; }
if [ -e $L/mutated ] && [ ! -e $L/restored.ok ]; then          # the supervisor was SIGKILLed, or its restore failed
  echo "the supervised phase ended after a change without a verified restore (exit $rc)" >> $L/stopped.txt
  locks --recover
  [ -e $L/restored.ok ] || echo "RESTORE INCOMPLETE (or the locks were not obtained for it): see $L" >&2
  exit 1
fi
[ -e $L/stopped.txt ] && exit 1
echo "STOP: the locked phase did not run or changed nothing (exit $rc); nothing changed" >&2
echo "locked phase without a change (exit $rc)" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok
exit 1
