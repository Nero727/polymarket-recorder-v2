#!/bin/bash
# The old-worker scanner of install_pkg_lean.sh under OS errors (QMS #160r4), on the box (it runs the scanner as root):
# a live process holds a replaced file (a deleted inode, like an older worker after the rename); the scanner, extracted
# from the installer, runs with no injection and with each injection of the handoff harness:
#   - EACCES on listing the holder's descriptors;
#   - EIO on reading their links;
#   - EPERM on the stat of the held descriptor.
# Each injection also makes the follow-up lookups fail with the same error: stat of /proc/PID and lstat of the
# descriptor, which are the probes os.path.exists / lexists use.
# NEW must name the holder with no injection and report INCOMPLETE with exit 2 under every injection.  OLD (optional)
# is reported for comparison only.
# Usage:  bash test_scan_errno.sh NEW_INSTALLER [OLD_INSTALLER]
set -u
NEW=$1; OLD=${2:-}
T=$(mktemp -d); cur=$T/segments_hourly.sh
echo "old" > $cur
sleep 300 7< $cur & holder=$!
sleep 0.5
echo "new" > $T/.new && mv -f $T/.new $cur                 # the holder keeps the old inode, now deleted
extract() { sed -n '/^import \(errno, \)\?os, sys$/,/^PY$/p' "$1" | sed '$d'; }
preamble() { cat <<EOF
import errno as _e, os as _os
_MODE, _PID = "$1", "$holder"
_listdir, _readlink, _stat, _lstat = _os.listdir, _os.readlink, _os.stat, _os.lstat
_mine = "/proc/" + _PID + "/fd"
_ERR = {"listdir_eacces": _e.EACCES, "readlink_eio": _e.EIO, "stat_eperm": _e.EPERM}.get(_MODE)
def _probe(p):
    return _ERR is not None and (p == "/proc/" + _PID or p.startswith(_mine + "/"))
def _raise(code, p):
    raise OSError(code, _os.strerror(code), p)
def listdir(p="."):
    if p == _mine and _MODE == "listdir_eacces":
        _raise(_e.EACCES, p)
    return _listdir(p)
def readlink(p, *a, **k):
    if _MODE == "readlink_eio" and p.startswith(_mine + "/"):
        _raise(_e.EIO, p)
    return _readlink(p, *a, **k)
def stat(p, *a, **k):
    if (_MODE == "stat_eperm" and p.startswith(_mine + "/")) or _probe(p):
        _raise(_ERR or _e.EPERM, p)
    return _stat(p, *a, **k)
def lstat(p, *a, **k):
    if _probe(p):
        _raise(_ERR, p)
    return _lstat(p, *a, **k)
_os.listdir, _os.readlink, _os.stat, _os.lstat = listdir, readlink, stat, lstat
EOF
}
fail=0
run() {   # $1 label, $2 installer, $3 mode -> "exit N | first output line"
  local out rc
  out=$({ preamble $3; extract $2; } | sudo -n /usr/bin/python3 -I - $cur 2>&1); rc=$?
  echo "$1 $3: exit $rc | $(echo "$out" | head -1)"
  LAST_RC=$rc; LAST_OUT=$out
}
for m in none listdir_eacces readlink_eio stat_eperm; do
  run NEW $NEW $m
  if [ $m = none ]; then
    [ $LAST_RC = 0 ] && [ "$LAST_OUT" = "/proc/$holder/fd/7" ] || { echo "  FAIL NEW must name the holder"; fail=1; }
  else
    [ $LAST_RC = 2 ] && echo "$LAST_OUT" | grep -q "^INCOMPLETE /proc/$holder/fd" || { echo "  FAIL NEW must be INCOMPLETE, exit 2"; fail=1; }
  fi
  [ -z "$OLD" ] || run OLD $OLD $m
done
kill $holder; rm -rf $T
[ $fail = 0 ] && echo "ALL PASS (NEW)" || { echo "FAILURES"; exit 1; }
