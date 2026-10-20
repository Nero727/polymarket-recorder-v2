#!/bin/bash
# Offline harness for install_pkg_lean.sh (QMS #160) in a sandbox: the package copy is the repo's package with the three
# files at their previous commit (old) and the incoming files at HEAD (new); paths and pins set by sed.  Cases: success;
# not the reviewed file; an installed file not the expected version; the copy not matching its manifest; a file
# changing during the lock wait; the locks not obtained; the locked phase killed after the changes; die() killed
# inside its restore.  Stubs: sudo, flock, python3 (can kill at the import check), cp (can kill inside the restore).
# Run from recorder_v4/production (a git checkout):  bash test_install_pkg_lean.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
PKG=$HERE/../package
FILES="raw_replay.py test_recorder_v4.py SHA256SUMS"
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
sha() { sha256sum "$1" | cut -c1-64; }
OLDREV=$(cd $PKG && git rev-parse "$(git log --format=%H -n1 -- raw_replay.py)~1")   # the parent of the package fix
setup() {
  SB=$(mktemp -d); export SB
  P=$SB/home/rv4_7b; I=$SB/home/rv4_pkg_lean_incoming
  mkdir -p $SB/bin $P $I $SB/home/rv4prod_records $SB/home/rv4_quality $SB/varlib
  (cd $PKG && for f in $(cut -d'*' -f2 SHA256SUMS); do mkdir -p $P/$(dirname $f); cp $f $P/$f; done)
  for f in $FILES; do (cd $PKG && git show $OLDREV:recorder_v4/package/$f) > $P/$f; cp $PKG/$f $I/$f; done
  cat > $SB/bin/sudo <<'EOF'
#!/bin/bash
[ "$1" = -n ] && shift
[ "$1" = -u ] && shift 2
exec "$@"
EOF
  cat > $SB/bin/flock <<'EOF'
#!/bin/bash
[ -e $SB/no_lock ] && exit 1
[ -e $SB/change_in_wait ] && echo "x" >> $SB/home/rv4_7b/test_recorder_v4.py
[ "$1" = -w ] && shift 2
shift
exec "$@"
EOF
  cat > $SB/bin/python3 <<'EOF'
#!/bin/bash
if [ -e $SB/kill_child ] && [[ "$*" == *ordinal_gaps* ]]; then kill -9 $PPID; exit 1; fi
if [ -e $SB/import_fails ] && [[ "$*" == *ordinal_gaps* ]]; then exit 1; fi
exec python "$@"
EOF
  cat > $SB/bin/cp <<'EOF'
#!/bin/bash
if [ -e $SB/kill_in_restore ] && [[ "$*" == *.restore* ]]; then rm -f $SB/kill_in_restore; kill -9 $PPID; exit 1; fi
exec /usr/bin/cp "$@"
EOF
  chmod +x $SB/bin/*
  local s=(-e "s#/home/ubuntu#$SB/home#g" -e "s#/var/lib/rv4_auxwatch#$SB/varlib#g" -e "s#mkdir -p -m 700#mkdir -p#")
  sed "${s[@]}" $HERE/install_pkg_lean.sh > $SB/install.sh
  python - $SB/install.sh $P $I <<'EOF'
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
olds() { for f in $FILES; do cmp -s <(cd $PKG && git show $OLDREV:recorder_v4/package/$f) $P/$f || return 1; done
         (cd $P && sha256sum -c --quiet SHA256SUMS); }
news() { for f in $FILES; do cmp -s $I/$f $P/$f || return 1; done; (cd $P && sha256sum -c --quiet SHA256SUMS); }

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

echo "G: the locked phase is killed after the changes -> restored and verified by the parent"
setup; touch $SB/kill_child; rc=$(inst)
check "exit 1, the old files, restored.ok" '[ "$rc" = 1 ] && olds && [ -e $(L)/restored.ok ] && grep -q "without a verified restore" $(L)/stopped.txt'
rm -rf $SB

echo "H: die() is killed inside its restore -> the parent still restores and verifies"
setup; touch $SB/import_fails $SB/kill_in_restore; rc=$(inst)          # die() runs, then is killed in its restore
check "exit 1, the old files, restored.ok" '[ "$rc" = 1 ] && olds && [ -e $(L)/restored.ok ]'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
