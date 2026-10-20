#!/bin/bash
# The lean loss_intervals into the aux/quality package copy (QMS #159/#160/#160r1/#160r2; DESIGN_QUALITY_OPS.md A18):
# replaces raw_replay.py, test_recorder_v4.py and SHA256SUMS in /home/ubuntu/rv4_7b.  The aux recorder (which runs from
# this copy) does not import raw_replay, so it is not restarted; the main recorder (/home/ubuntu/rv4) is not touched.
#   - Consumption fails closed (#160r2): the only reader of these files, the validation worker (segments_hourly.sh,
#     under the heavy lock), refuses a batch while the copy does not match its manifest.  Every mixed state fails that
#     check.  The preflight requires that worker version (install_worker_pkgcheck.sh first).
#   - The whole run is in its own session (setsid: no terminal signal reaches it).  It owns the installer lock
#     $R/.install_pkg_lean.lock for its whole lifecycle and creates its records directory exclusively (#160 R2).
#   - Pinned old and new files; the copy must match its current manifest first (sha256sum -c).
#   - Old worker code is drained before any change (QMS #160r2 RC1).  A worker invocation that opened an older
#     segments_hourly.sh (a deleted or different inode in /proc/*/fd) still runs the unchecked code.  Inside both
#     locks, the locked phase waits up to DRAIN_S for every such process to end; any that reaches flock -n meanwhile
#     fails and exits.  If any remains, or the scan cannot be completed (#160r3), the run STOPs before any change.
#     New invocations run the installed checking worker (its hash is in the preflight).  So no older worker exists
#     when the copy is first changed, and none can start after.
#   - Both locks (the aux watch's and the worker's heavy lock) are taken once by root flock processes.  setpriv drops
#     to ubuntu without closing descriptors (sudo would close them), so the supervisor AND the locked phase hold both
#     locks.  Either one alone keeps them held (#160r2).
#   - The supervisor runs the locked phase as a child.  Whenever a change was recorded without done or a verified
#     restore (the child killed, or die() killed inside its restore), it restores under the same locks, with up to 3
#     attempts.  INT, TERM, HUP and PIPE are ignored from the supervisor down.
#   - Inside the locks, the locked phase:
#       - checks the pins and the manifest again;
#       - backs up the three files (each backup validated);
#       - replaces them atomically;
#       - verifies the new manifest and the import.
#   - The locks are released before a verified outcome only when BOTH the supervisor and the locked phase are
#     SIGKILLed, or when every restore attempt failed (#160r1 RC2).  The worker then refuses the mixed copy.
#   - The session then takes the locks again: a completed install is never undone (done is kept), else it restores
#     (3 attempts).  Failing that, RESTORE INCOMPLETE: the records stay, a rerun refuses, and the worker keeps refusing
#     until "bash install_pkg_lean.sh --rescue" succeeds (the same recovery, under the installer lock and both locks).
# A stop before any change writes unchanged.ok; restored.ok only follows a verified restore.
# The modes --session, --supervise, --locked, --recover and --rescue-session are internal.
# The workstation first copies the three files and this script into /home/ubuntu/rv4_pkg_lean_incoming/.
# Run as: bash /home/ubuntu/rv4_pkg_lean_incoming/install_pkg_lean.sh
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_pkg_lean_incoming; P=/home/ubuntu/rv4_7b; Q=/home/ubuntu/rv4_quality; R=/home/ubuntu/rv4prod_records
L=$R/install_pkg_lean; ILOCK=$R/.install_pkg_lean.lock; AUXLOCK=/var/lib/rv4_auxwatch/.lock; HEAVY=$Q/.heavy.lock
FILES="raw_replay.py test_recorder_v4.py SHA256SUMS"
WORKER=b0b11474f45f071496b0cac3b3dbec8b72b7c2844bfb449bd7ad1646f7f1bed4   # segments_hourly.sh with the manifest check
DRAIN_S=120                                     # the longest wait for older worker invocations to end (inside the locks)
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

restore_once() {
  local ok=1 f
  [ -e $L/mutated ] || { date -u +%FT%TZ > $L/unchanged.ok; return 0; }   # nothing was changed: no restore to claim
  if [ -e $L/mutated ]; then
    for f in $(tac $L/mutated); do
      cp -p $L/$f.before $P/.$f.restore && mv -f $P/.$f.restore $P/$f || ok=0
    done
    for f in $FILES; do [ "$(sha256sum $P/$f | cut -c1-64)" = "$(old $f)" ] || ok=0; done
    (cd $P && sha256sum -c --quiet SHA256SUMS) || ok=0
  fi
  [ $ok = 1 ] && date -u +%FT%TZ > $L/restored.ok
}
restore() {                                 # up to 3 attempts; restored.ok only after a verified old copy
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
  if [ -e $L/restored.ok ]; then echo "the old package files are back; a rerun may follow" >&2
  elif [ -e $L/unchanged.ok ]; then echo "nothing was changed; a rerun may follow" >&2
  else echo "RESTORE INCOMPLETE: see $L" >&2; fi
  exit 1
}
preflight() {
  local f
  for f in $FILES; do
    [ "$(sha256sum $I/$f | cut -c1-64)" = "$(new $f)" ] || { echo "$f is not the reviewed file"; return 1; }
    [ "$(sha256sum $P/$f | cut -c1-64)" = "$(old $f)" ] || { echo "the installed $f is not the expected version"; return 1; }
  done
  (cd $P && sha256sum -c --quiet SHA256SUMS) || { echo "the package copy does not match its manifest"; return 1; }
  [ "$(sha256sum $Q/segments_hourly.sh | cut -c1-64)" = "$WORKER" ] \
    || { echo "the worker's package check (install_worker_pkgcheck.sh) is not installed"; return 1; }
  python3 -I -c "import ast, sys; ast.parse(open(sys.argv[1]).read())" $I/raw_replay.py || { echo "syntax"; return 1; }
}
old_workers() {   # QMS #160r2/#160r3 RC1: every descriptor of every live process, as root
  # Prints each /proc/PID/fd/N that holds an older segments_hourly.sh (the path, or the path " (deleted)", with another
  # inode than the installed file).  Exit 0 only after a complete enumeration.  The failing call's own errno decides
  # (#160r4): ENOENT or ESRCH means the process or descriptor is gone (skipped: it holds nothing); any other error is
  # printed as INCOMPLETE, with exit 2.  There is no second existence probe.  Any failure of sudo or python3, or of the
  # /proc listing or the stat of the installed file, is a nonzero exit too.
  sudo -n /usr/bin/python3 -I - "$Q/segments_hourly.sh" <<'PY'
import errno, os, sys
GONE = (errno.ENOENT, errno.ESRCH)
cur = sys.argv[1]
st = os.stat(cur)
key = (st.st_dev, st.st_ino)
old, gaps = [], []
for pid in os.listdir("/proc"):
    if not pid.isdigit():
        continue
    d = "/proc/" + pid + "/fd"
    try:
        fds = os.listdir(d)
    except OSError as e:
        if e.errno in GONE:
            continue                                  # the process is gone
        gaps.append(d + ": " + str(e))
        continue
    for fd in fds:
        p = d + "/" + fd
        try:
            t = os.readlink(p)
            if t not in (cur, cur + " (deleted)"):
                continue
            s = os.stat(p)
        except OSError as e:
            if e.errno in GONE:
                continue                              # the descriptor or the process is gone
            gaps.append(p + ": " + str(e))
            continue
        if (s.st_dev, s.st_ino) != key:
            old.append(p)
for p in old:
    print(p)
for g in gaps:
    print("INCOMPLETE " + g)
sys.exit(2 if gaps else 0)
PY
}
drain() {        # inside the locks: wait for every older worker invocation to end; 1 if any remains or the scan fails
  local t0=$SECONDS out rc
  while :; do
    out=$(old_workers); rc=$?
    [ $rc = 0 ] || { echo "the process scan did not complete (exit $rc):" $out; return 1; }
    [ -z "$out" ] && return 0
    [ $((SECONDS - t0)) -lt $DRAIN_S ] || { echo "older worker invocations still run:" $out; return 1; }
    sleep 2
  done
}
locks() {   # both locks held by root flock processes; setpriv keeps their descriptors for every process below
  sudo -n flock -w 600 $AUXLOCK flock -w 3600 $HEAVY setpriv --reuid=ubuntu --regid=ubuntu --init-groups \
    bash "$SELF" "$@"
}

case "${1:-}" in
  "") exec setsid -w bash "$SELF" --session ;;
  --session) ;;
  --rescue) exec setsid -w bash "$SELF" --rescue-session ;;
  --rescue-session)                          # after a RESTORE INCOMPLETE: recover under the installer lock and both locks
    trap '' HUP PIPE
    exec 8>>$ILOCK || exit 1
    flock -n 8 || { echo "STOP: another install_pkg_lean.sh run holds $ILOCK" >&2; exit 1; }
    [ -e $L/mutated ] || { echo "STOP: no recorded change in $L to recover" >&2; exit 1; }
    locks --recover
    [ -e $L/done ] && { echo "the install had completed; nothing restored"; exit 0; }
    [ -e $L/restored.ok ] && { echo "the old package files are back (verified)"; exit 0; }
    echo "RESTORE INCOMPLETE: see $L" >&2; exit 1 ;;
  --recover)                                 # never undoes a completed install
    [ -e $L/done ] && exit 0
    [ -e $L/restored.ok ] && exit 0
    restore && exit 0; exit 1 ;;
  --supervise)
    trap '' INT TERM HUP PIPE
    bash "$SELF" --locked
    rc=$?
    [ -e $L/done ] && exit 0
    if [ -e $L/mutated ] && [ ! -e $L/restored.ok ]; then
      echo "the locked phase ended after a change without a verified restore (exit $rc); restoring under the same locks" \
        >> $L/stopped.txt
      restore || echo "every restore attempt under the supervisor failed" >> $L/stopped.txt
    fi
    exit 1 ;;
  --locked)
    if ! why=$(preflight && drain); then
      echo "STOP: $why (re-checked inside the locks); nothing changed" >&2
      echo "$why (inside the locks)" >> $L/stopped.txt; date -u +%FT%TZ > $L/unchanged.ok; exit 1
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
  # both supervised processes were SIGKILLed, or every restore under the supervisor failed: the locks again
  echo "the supervised phase ended without done or a verified restore (exit $rc); recovering under the locks again" \
    >> $L/stopped.txt
  locks --recover
fi
[ -e $L/done ] && { echo "the lean loss_intervals installed into $P; records in $L"; exit 0; }
{ [ -e $L/restored.ok ] || [ -e $L/unchanged.ok ]; } && [ -e $L/stopped.txt ] && exit 1
if [ -e $L/mutated ]; then
  echo "RESTORE INCOMPLETE (or the locks were not obtained for it): see $L; the worker refuses the copy until" \
       "'bash $SELF --rescue' succeeds" >&2
  exit 1
fi
[ -e $L/stopped.txt ] && exit 1
echo "STOP: the locked phase did not run or changed nothing (exit $rc); nothing changed" >&2
echo "locked phase without a change (exit $rc)" >> $L/stopped.txt; date -u +%FT%TZ > $L/unchanged.ok
exit 1
