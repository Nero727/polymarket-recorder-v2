#!/bin/bash
# Harness for install_pkg_lean.sh (QMS #160r2), on Linux with the real flock and setsid, in a sandbox.  The package
# copy is the package directory next to this one, with the three files at their old versions from OLD_DIR; the
# incoming files are the package's; the worker script is this directory's segments_hourly.sh.  Paths and pins are
# set by sed and python3.
# Stubs:
#   sudo      drops -n; runs the installer's process scan with the real sudo (as root);
#   setpriv   drops its options;
#   flock     a wrapper around the real one: it can fail, or change a file while waiting;
#   python3   can kill the locked phase at its import check, or fail it;
#   cp        can kill the locked phase inside a restore, fail every restore copy, or fail the first backup;
#   install   can pause, or kill between replacements: the locked phase, the supervisor, or both;
#   mkdir     can pause before the records directory is created.
# A consumer behaves like the worker: it waits for a lock, checks the copy against its manifest, and records "used" or
# "refused" with the state it saw (old, new, mixed).
# Cases:
#   A-F  success, and the stops before any change: not the reviewed file; an installed file not the expected
#        version; the copy not matching its manifest; a file changing during the lock wait; the locks not obtained.
#   G    the locked phase is killed after the changes;
#   H    die() is killed inside its restore;
#   I    the locked phase is killed between replacements while a heavy-lock and an aux-lock consumer wait;
#   J    a second invocation during a run;
#   K    the supervisor is killed and the locked phase survives and completes (consumers wait);
#   K2   the supervisor is killed and the locked phase survives and fails;
#   L    a second invocation before the first creates its records;
#   M    both supervised processes are killed between replacements (consumers wait);
#   N    every restore fails (consumers wait), and the session's recovery fails too: refusal everywhere, then --rescue;
#   P    the worker's package check is not installed: STOP before any change;
#   Q    the first backup fails: STOP, unchanged.ok and no restored.ok (nothing was changed).
# Run on the box:  OLD_DIR=<dir with the three old files> bash test_install_pkg_lean.sh [INSTALLER]
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
PKG=$HERE/../package
INSTALLER=${1:-$HERE/install_pkg_lean.sh}
FILES="raw_replay.py test_recorder_v4.py SHA256SUMS"
: "${OLD_DIR:?set OLD_DIR to the directory with the three old files}"
REAL_FLOCK=$(command -v flock); REAL_PY=$(command -v python3); REAL_CP=$(command -v cp); REAL_INSTALL=$(command -v install)
REAL_MKDIR=$(command -v mkdir)
export REAL_FLOCK REAL_PY REAL_CP REAL_INSTALL REAL_MKDIR
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
setup() {
  SB=$(mktemp -d); export SB
  P=$SB/home/rv4_7b; I=$SB/home/rv4_pkg_lean_incoming
  mkdir -p $SB/bin $P $I $SB/home/rv4prod_records $SB/home/rv4_quality $SB/varlib
  (cd $PKG && for f in $(cut -d'*' -f2 SHA256SUMS); do mkdir -p $P/$(dirname $f); cp $f $P/$f; done)
  for f in $FILES; do cp $OLD_DIR/$f $P/$f; cp $PKG/$f $I/$f; done
  cp $HERE/segments_hourly.sh $SB/home/rv4_quality/segments_hourly.sh
  cat > $SB/bin/sudo <<'EOF'
#!/bin/bash
[ "$1" = -n ] && shift
if [ "$1" = /usr/bin/python3 ] && [ "$2" = -I ] && [ "$3" = - ]; then exec /usr/bin/sudo -n "$@"; fi   # the scan, as root
exec "$@"
EOF
  printf '#!/bin/bash\nwhile [[ "$1" == --* ]]; do shift; done\nexec "$@"\n' > $SB/bin/setpriv
  cat > $SB/bin/flock <<'EOF'
#!/bin/bash
if [ "$1" = -w ]; then
  [ -e $SB/no_lock ] && exit 1
  [ -e $SB/change_in_wait ] && echo "x" >> $SB/home/rv4_7b/test_recorder_v4.py
fi
exec $REAL_FLOCK "$@"
EOF
  cat > $SB/bin/python3 <<'EOF'
#!/bin/bash
if [ -e $SB/kill_child ] && [[ "$*" == *ordinal_gaps* ]]; then kill -9 $PPID; exit 1; fi
if [ -e $SB/import_fails ] && [[ "$*" == *ordinal_gaps* ]]; then exit 1; fi
exec $REAL_PY "$@"
EOF
  cat > $SB/bin/cp <<'EOF'
#!/bin/bash
if [ -e $SB/kill_in_restore ] && [[ "$*" == *.restore* ]]; then rm -f $SB/kill_in_restore; kill -9 $PPID; exit 1; fi
if [ -e $SB/restore_fails ] && [[ "$*" == *.restore* ]]; then exit 1; fi
if [ -e $SB/backup_fails ] && [[ "$*" == *raw_replay.py.tmp* ]]; then exit 1; fi
exec $REAL_CP "$@"
EOF
  cat > $SB/bin/install <<'EOF'
#!/bin/bash
if [[ "$*" == *.raw_replay.py.new* ]] && [ -e $SB/pause ]; then
  touch $SB/paused; while [ -e $SB/pause ]; do sleep 0.1; done
fi
if [[ "$*" == *.test_recorder_v4.py.new* ]]; then                 # raw_replay.py is already the new one
  sup=$(ps -o ppid= -p $PPID | tr -d ' ')
  if [ -e $SB/kill_between ]; then touch $SB/reader_go; sleep 1; kill -9 $PPID; exit 1; fi
  if [ -e $SB/kill_both ]; then touch $SB/reader_go; sleep 1; kill -9 $PPID $sup; exit 1; fi
  if [ -e $SB/kill_supervisor ]; then touch $SB/reader_go; sleep 1; kill -9 $sup; sleep 2; fi   # this child goes on
fi
exec $REAL_INSTALL "$@"
EOF
  cat > $SB/bin/mkdir <<'EOF'
#!/bin/bash
if [ -e $SB/pause_mkdir ] && [[ "$*" == *install_pkg_lean* ]]; then
  touch $SB/paused_mkdir; while [ -e $SB/pause_mkdir ]; do sleep 0.1; done
fi
exec $REAL_MKDIR "$@"
EOF
  cat > $SB/consume.sh <<'EOF'
#!/bin/bash
# the worker's view: $1 output; P, OLD_DIR, I, LDIR from the environment
st() { for f in raw_replay.py test_recorder_v4.py SHA256SUMS; do sha256sum $1/$f | cut -c1-64; done | tr '\n' ' '; }
k=mixed; [ "$(st $P)" = "$(st $OLD_DIR)" ] && k=old; [ "$(st $P)" = "$(st $I)" ] && k=new
if (cd $P && sha256sum -c --quiet --strict SHA256SUMS) > /dev/null 2>&1; then echo "used $k" > $1; else echo "refused $k" > $1; fi
[ -e $LDIR/restored.ok ] && echo restored_before >> $1
[ -e $LDIR/done ] && echo done_before >> $1
exit 0
EOF
  chmod +x $SB/bin/*
  local s=(-e "s#/home/ubuntu#$SB/home#g" -e "s#/var/lib/rv4_auxwatch#$SB/varlib#g" -e "s#mkdir -m 700#mkdir#")
  sed "${s[@]}" $INSTALLER > $SB/install.sh
  $REAL_PY - $SB/install.sh $P $I <<'EOF'
import sys, re, hashlib, pathlib
p, old_dir, new_dir = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2]), pathlib.Path(sys.argv[3])
s = p.read_text()
for fn, d in (("old() { case", old_dir), ("new() { case", new_dir)):
    i = s.index(fn); j = s.index("esac; }", i); blk = s[i:j]
    for f in ("raw_replay.py", "test_recorder_v4.py", "SHA256SUMS"):
        h = hashlib.sha256((d / f).read_bytes()).hexdigest()
        blk = re.sub(rf"(  {re.escape(f)}\) echo )[0-9a-f]{{64}};;", rf"\g<1>{h};;", blk)
    s = s[:i] + blk + s[j:]
p.write_text(s)
EOF
}
inst() { PATH=$SB/bin:$PATH bash $SB/install.sh "$@" > $SB/out.txt 2>&1; echo $?; }
L() { echo $SB/home/rv4prod_records/install_pkg_lean; }
olds() { for f in $FILES; do cmp -s $OLD_DIR/$f $P/$f || return 1; done; (cd $P && sha256sum -c --quiet SHA256SUMS); }
news() { for f in $FILES; do cmp -s $I/$f $P/$f || return 1; done; (cd $P && sha256sum -c --quiet SHA256SUMS); }
consumer() {   # $1 lock file, $2 output: waits for reader_go, then for the lock, then looks like the worker
  ( while [ ! -e $SB/reader_go ]; do sleep 0.05; done
    P=$P OLD_DIR=$OLD_DIR I=$I LDIR=$(L) $REAL_FLOCK -w 90 $1 bash $SB/consume.sh $2 ) &
}
consumers() { consumer $SB/home/rv4_quality/.heavy.lock $SB/seen_heavy; consumer $SB/varlib/.lock $SB/seen_aux; }
never_mixed() { [ -s $1 ] && ! grep -q "^used mixed" $1; }

echo "A: success"
setup; rc=$(inst)
check "exit 0, done, the new files and a verified manifest" '[ "$rc" = 0 ] && [ -e $(L)/done ] && news'
rm -rf $SB

echo "B: not the reviewed file -> STOP before any change"
setup; echo "# x" >> $I/raw_replay.py; rc=$(inst)
check "exit 1, the old files, no mutation" '[ "$rc" = 1 ] && olds && [ ! -e $(L)/mutated ]'
rm -rf $SB

echo "C: an installed file is not the expected version -> STOP"
setup; echo "# y" >> $P/raw_replay.py; rc=$(inst)
check "exit 1, no mutation" '[ "$rc" = 1 ] && [ ! -e $(L)/mutated ] && grep -q "not the expected version" $(L)/stopped.txt'
rm -rf $SB

echo "D: the copy does not match its manifest -> STOP"
setup; echo "# z" >> $P/book_verify.py; rc=$(inst)
check "exit 1, no mutation" '[ "$rc" = 1 ] && [ ! -e $(L)/mutated ] && grep -q "does not match its manifest" $(L)/stopped.txt'
rm -rf $SB

echo "E: a file changes during the lock wait -> STOP inside the locks"
setup; touch $SB/change_in_wait; rc=$(inst)
check "exit 1, nothing installed, stopped inside the locks" '[ "$rc" = 1 ] && [ ! -e $(L)/mutated ] && grep -q "inside the locks" $(L)/stopped.txt'
rm -rf $SB

echo "F: the locks are not obtained -> STOP"
setup; touch $SB/no_lock; rc=$(inst)
check "exit 1, the old files, nothing changed" '[ "$rc" = 1 ] && olds && grep -q "nothing changed" $SB/out.txt'
rm -rf $SB

echo "G: the locked phase is killed after the changes -> restored by the supervisor under the same locks"
setup; touch $SB/kill_child; rc=$(inst)
check "exit 1, the old files, restored.ok, under the same locks" '[ "$rc" = 1 ] && olds && [ -e $(L)/restored.ok ] && grep -q "restoring under the same locks" $(L)/stopped.txt'
rm -rf $SB

echo "H: die() is killed inside its restore -> the supervisor still restores and verifies"
setup; touch $SB/import_fails $SB/kill_in_restore; rc=$(inst)
check "exit 1, the old files, restored.ok" '[ "$rc" = 1 ] && olds && [ -e $(L)/restored.ok ] && grep -q "restoring under the same locks" $(L)/stopped.txt'
rm -rf $SB

echo "I: the locked phase killed between replacements, consumers waiting -> they get the restored old copy"
setup; touch $SB/kill_between; consumers; rc=$(inst); wait
check "exit 1, the old files, restored.ok" '[ "$rc" = 1 ] && olds && [ -e $(L)/restored.ok ]'
check "both consumers: used old, after the restore" 'for x in heavy aux; do grep -q "^used old" $SB/seen_$x && grep -q restored_before $SB/seen_$x || exit 1; done'
rm -rf $SB

echo "J: a second invocation during a run -> it stops and leaves the run's records alone; the run completes (R2)"
setup; touch $SB/pause
( PATH=$SB/bin:$PATH bash $SB/install.sh > $SB/out_a.txt 2>&1; echo $? > $SB/rc_a ) &
while [ ! -e $SB/paused ]; do sleep 0.1; done
before=$(cd $(L) && ls -l --time-style=+%s.%N | md5sum)
rc_b=$(inst)
after=$(cd $(L) && ls -l --time-style=+%s.%N | md5sum)
rm -f $SB/pause; wait
check "the second exits 1 at the installer lock" '[ "$rc_b" = 1 ] && grep -q "another install_pkg_lean.sh run holds" $SB/out.txt'
check "the run's records are untouched by it" '[ "$before" = "$after" ] && [ ! -e $(L)/stopped.txt ]'
check "the first completes: exit 0, done, the new files" '[ "$(cat $SB/rc_a)" = 0 ] && [ -e $(L)/done ] && news'
rm -rf $SB

echo "K: the supervisor killed, the locked phase survives and completes -> consumers wait for it; nothing undone"
setup; touch $SB/kill_supervisor; consumers; rc=$(inst); wait
check "exit 0, done, the new files kept (the recovery waited and undid nothing)" '[ "$rc" = 0 ] && [ -e $(L)/done ] && news && grep -q "recovering under the locks again" $(L)/stopped.txt'
check "both consumers: used new, after done" 'for x in heavy aux; do grep -q "^used new" $SB/seen_$x && grep -q done_before $SB/seen_$x || exit 1; done'
rm -rf $SB

echo "K2: the supervisor killed, the locked phase survives and fails -> it restores; consumers get the old copy"
setup; touch $SB/kill_supervisor $SB/import_fails; consumers; rc=$(inst); wait
check "exit 1, the old files, restored.ok" '[ "$rc" = 1 ] && olds && [ -e $(L)/restored.ok ] && [ ! -e $(L)/done ]'
check "both consumers: used old, after the restore" 'for x in heavy aux; do grep -q "^used old" $SB/seen_$x && grep -q restored_before $SB/seen_$x || exit 1; done'
rm -rf $SB

echo "L: a second invocation before the first creates its records -> it stops at the installer lock (R2)"
setup; touch $SB/pause_mkdir
( PATH=$SB/bin:$PATH bash $SB/install.sh > $SB/out_a.txt 2>&1; echo $? > $SB/rc_a ) &
while [ ! -e $SB/paused_mkdir ]; do sleep 0.1; done
( PATH=$SB/bin:$PATH bash $SB/install.sh > $SB/out.txt 2>&1; echo $? > $SB/rc_b ) &
sleep 3; rm -f $SB/pause_mkdir; wait
check "the second exits 1 at the installer lock" '[ "$(cat $SB/rc_b)" = 1 ] && grep -q "another install_pkg_lean.sh run holds" $SB/out.txt'
check "one run's records only: done, no stopped.txt, the new files" '[ "$(cat $SB/rc_a)" = 0 ] && [ -e $(L)/done ] && [ ! -e $(L)/stopped.txt ] && news'
rm -rf $SB

echo "M: both supervised processes killed between replacements, consumers waiting -> a mixed copy is never used"
setup; touch $SB/kill_both; consumers; rc=$(inst); wait
check "exit 1, the old files, restored.ok by the session's recovery" '[ "$rc" = 1 ] && olds && [ -e $(L)/restored.ok ] && grep -q "recovering under the locks again" $(L)/stopped.txt'
check "the heavy-lock consumer never used a mixed copy" 'never_mixed $SB/seen_heavy'
check "the aux-lock consumer never used a mixed copy" 'never_mixed $SB/seen_aux'
rm -rf $SB

echo "N: every restore fails, consumers waiting -> refusal everywhere, records kept, a rerun refuses; --rescue restores"
setup; touch $SB/kill_between $SB/restore_fails; consumers; rc=$(inst); wait
check "exit 1, RESTORE INCOMPLETE, no restored.ok, the records kept" '[ "$rc" = 1 ] && grep -q "RESTORE INCOMPLETE" $SB/out.txt && [ ! -e $(L)/restored.ok ] && [ -e $(L)/mutated ] && [ -e $(L)/raw_replay.py.before ] && [ "$(grep -c "^restore attempt" $(L)/stopped.txt)" = 6 ]'
check "both consumers refused the mixed copy" 'for x in heavy aux; do grep -q "^refused mixed" $SB/seen_$x || exit 1; done'
rc2=$(inst)
check "a rerun refuses: the records are not a restored failed run" '[ "$rc2" = 1 ] && grep -q "is not a restored or unchanged failed run" $SB/out.txt && [ ! -e $(L)/restored.ok ]'
rm -f $SB/restore_fails; rc3=$(inst --rescue)
check "--rescue restores and verifies" '[ "$rc3" = 0 ] && grep -q "old package files are back" $SB/out.txt && olds && [ -e $(L)/restored.ok ]'
rm -rf $SB

echo "P: the worker's package check is not installed -> STOP before any change"
setup; echo "# old worker" >> $SB/home/rv4_quality/segments_hourly.sh; rc=$(inst)
check "exit 1, the old files, no mutation" '[ "$rc" = 1 ] && olds && [ ! -e $(L)/mutated ] && grep -q "package check" $(L)/stopped.txt'
rm -rf $SB

echo "Q: the first backup fails -> STOP; unchanged.ok, no restored.ok (nothing was changed)"
setup; touch $SB/backup_fails; rc=$(inst)
check "exit 1, the old files, unchanged.ok, no restored.ok, no mutation" '[ "$rc" = 1 ] && olds && [ -e $(L)/unchanged.ok ] && [ ! -e $(L)/restored.ok ] && [ ! -e $(L)/mutated ] && grep -q "backup of raw_replay.py" $(L)/stopped.txt && grep -q "nothing was changed" $SB/out.txt'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
