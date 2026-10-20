#!/bin/bash
# Harness for install_pkg_lean.sh (QMS #160r1), on Linux with the real flock and setsid, in a sandbox.  The package
# copy is the package directory next to this one, with the three files at their old versions from OLD_DIR; the
# incoming files are the package's.  Paths and pins are set by sed and python3.
# Stubs: sudo (drops -n and -u USER), flock (a wrapper around the real one: it can fail, or change a file while
# waiting), python3 (can kill the locked phase at its import check), cp (can kill it inside the restore), install (can
# pause, or kill the locked phase -- or it and its supervisor -- between replacements), mkdir (can pause before the
# records directory is created).
# Cases:
#   A  success;
#   B  not the reviewed file;
#   C  an installed file is not the expected version;
#   D  the copy does not match its manifest;
#   E  a file changes during the lock wait;
#   F  the locks are not obtained;
#   G  the locked phase is killed after the changes;
#   H  die() is killed inside its restore;
#   I  the locked phase is killed between replacements while a heavy-lock reader and an aux-lock reader wait: they
#      see only the old package, restored (R1);
#   J  a second invocation during a run: it stops, writes nothing into the run's records, and the run completes (R2);
#   K  the supervisor itself is killed: the session takes the locks again and restores;
#   L  a second invocation before the first has created its records: it stops at the installer lock (R2).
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
  cat > $SB/bin/sudo <<'EOF'
#!/bin/bash
[ "$1" = -n ] && shift
[ "$1" = -u ] && shift 2
exec "$@"
EOF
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
exec $REAL_CP "$@"
EOF
  cat > $SB/bin/install <<'EOF'
#!/bin/bash
if [[ "$*" == *.raw_replay.py.new* ]] && [ -e $SB/pause ]; then
  touch $SB/paused; while [ -e $SB/pause ]; do sleep 0.1; done
fi
if [[ "$*" == *.test_recorder_v4.py.new* ]] && [ -e $SB/kill_between ]; then     # raw_replay.py is already new
  touch $SB/reader_go; sleep 1                                                   # the readers now wait on the locks
  kill -9 $PPID; exit 1
fi
if [[ "$*" == *.test_recorder_v4.py.new* ]] && [ -e $SB/kill_supervisor ]; then
  sup=$(ps -o ppid= -p $PPID | tr -d ' '); kill -9 $PPID $sup; exit 1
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
inst() { PATH=$SB/bin:$PATH bash $SB/install.sh > $SB/out.txt 2>&1; echo $?; }
L() { echo $SB/home/rv4prod_records/install_pkg_lean; }
olds() { for f in $FILES; do cmp -s $OLD_DIR/$f $P/$f || return 1; done; (cd $P && sha256sum -c --quiet SHA256SUMS); }
news() { for f in $FILES; do cmp -s $I/$f $P/$f || return 1; done; (cd $P && sha256sum -c --quiet SHA256SUMS); }
reader() {   # $1 lock file, $2 output: waits for reader_go, then for the lock; records the package state it sees
  ( while [ ! -e $SB/reader_go ]; do sleep 0.05; done
    $REAL_FLOCK -w 60 $1 bash -c "for f in $FILES; do sha256sum $P/\$f | cut -c1-64; done > $2
      (cd $P && sha256sum -c --quiet SHA256SUMS) && echo manifest_ok >> $2 || echo manifest_bad >> $2
      [ -e $(L)/restored.ok ] && echo restored_before >> $2" ) &
}
saw_old() { [ "$(head -3 $1)" = "$(for f in $FILES; do sha256sum $OLD_DIR/$f | cut -c1-64; done)" ] \
            && grep -q manifest_ok $1 && grep -q restored_before $1; }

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
check "exit 1, the old files, restored.ok, under the same locks" '[ "$rc" = 1 ] && olds && [ -e $(L)/restored.ok ] && grep -q "restored under the same locks" $(L)/stopped.txt'
rm -rf $SB

echo "H: die() is killed inside its restore -> the supervisor still restores and verifies"
setup; touch $SB/import_fails $SB/kill_in_restore; rc=$(inst)
check "exit 1, the old files, restored.ok" '[ "$rc" = 1 ] && olds && [ -e $(L)/restored.ok ] && grep -q "restored under the same locks" $(L)/stopped.txt'
rm -rf $SB

echo "I: killed between replacements while lock readers wait -> they see only the old package, restored (R1)"
setup; touch $SB/kill_between
reader $SB/home/rv4_quality/.heavy.lock $SB/seen_heavy; reader $SB/varlib/.lock $SB/seen_aux
rc=$(inst); wait
check "exit 1, the old files, restored.ok" '[ "$rc" = 1 ] && olds && [ -e $(L)/restored.ok ]'
check "the heavy-lock reader saw the old package, after the restore" 'saw_old $SB/seen_heavy'
check "the aux-lock reader saw the old package, after the restore" 'saw_old $SB/seen_aux'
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

echo "K: the supervisor itself is killed -> the session takes the locks again and restores"
setup; touch $SB/kill_supervisor; rc=$(inst)
check "exit 1, the old files, restored.ok, the supervised phase recorded" '[ "$rc" = 1 ] && olds && [ -e $(L)/restored.ok ] && grep -q "supervised phase ended" $(L)/stopped.txt'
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

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
