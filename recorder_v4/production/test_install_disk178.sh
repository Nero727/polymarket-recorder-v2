#!/bin/bash
# Offline harness for install_disk178.sh (QMS #178) in a sandbox (paths and pins set by sed; sudo, root ownership and
# crontab stubbed): success; a new file does not import (every change undone); not the reviewed file; an installed
# file not the expected version; a file changes during the lock wait; the lock not obtained; the locked phase killed
# after its changes; die() killed inside its restore; a new file exists already; the crontab write fails.
# Linux (the box): bash test_install_disk178.sh, from a directory holding the seven files and this harness.
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
FILES="eligibility.py rv4_research.py eligibility_run.sh"
ADDED="convert_labels.py prune_rpc.py prune_rpc.sh"
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
sha() { sha256sum "$1" | cut -c1-64; }
setup() {                               # $1: an alternative rv4_research.py to install (default: the real one)
  SB=$(mktemp -d); export SB
  Q=$SB/home/rv4_quality; I=$SB/home/rv4_disk178_incoming
  mkdir -p $SB/bin $Q $I $SB/home/rv4prod_records $SB/rl $SB/cron.d
  for f in $FILES; do echo "x = 'old $f'" > $Q/$f; cp $HERE/$f $I/; done
  for f in $ADDED legacy_prune.py; do cp $HERE/$f $I/; done
  [ -n "${1:-}" ] && cp $1 $I/rv4_research.py
  printf '30 1 * * * /home/ubuntu/.config/gdrive/prune_csv.sh\n' > $SB/crontab
  cat > $SB/bin/flock <<'EOF'
#!/bin/bash
[ -e $SB/no_lock ] && exit 1
[ -e $SB/change_in_wait ] && echo "x = 'changed'" > $SB/home/rv4_quality/rv4_research.py
[ "$1" = -w ] && shift 2
shift
exec "$@"
EOF
  cat > $SB/bin/python3 <<'EOF'
#!/bin/bash
if [ -e $SB/kill_child ] && [[ "$*" == *write_label* ]]; then kill -9 $PPID; exit 1; fi
exec /usr/bin/python3 "$@"
EOF
  cat > $SB/bin/cp <<'EOF'
#!/bin/bash
if [ -e $SB/kill_in_restore ] && [[ "$*" == *.restore* ]]; then rm -f $SB/kill_in_restore; kill -9 $PPID; exit 1; fi
exec /usr/bin/cp "$@"
EOF
  cat > $SB/bin/crontab <<'EOF'
#!/bin/bash
case "${1:-}" in
  -l) [ -e $SB/crontab ] && cat $SB/crontab || { echo "no crontab" >&2; exit 1; };;
  -) [ -e $SB/crontab_fail ] && exit 1; t=$(mktemp); cat > $t; mv $t $SB/crontab;;   # all input read first
  *) [ -e $SB/crontab_fail ] && rm -f $SB/crontab_fail; cat "$1" > $SB/crontab;;
esac
EOF
  chmod +x $SB/bin/*
  local s=(-e "s#/home/ubuntu#$SB/home#g" -e "s#mkdir -p -m 700#mkdir -p#" -e "s#sudo -n ##g"
           -e "s#-o root -g root ##g" -e "s#RL=/usr/local/lib/rv4prod#RL=$SB/rl#" -e "s#CD=/etc/cron.d/#CD=$SB/cron.d/#")
  sed "${s[@]}" $HERE/install_disk178.sh > $SB/install.sh
  python3 - $SB/install.sh $I $Q <<'EOF'
import sys, re, hashlib, pathlib
p, inc, q = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2]), pathlib.Path(sys.argv[3])
s = p.read_text()
def section(name):
    a = s.index(f"{name}() {{ case"); return s[a:s.index("esac; }", a)]
old, new = section("old"), section("new")
for f in ("eligibility.py", "rv4_research.py", "eligibility_run.sh"):          # old(): the sandbox's old files
    h = hashlib.sha256((q / f).read_bytes()).hexdigest()
    old2 = re.sub(rf"(  {re.escape(f)}\) echo )[0-9a-f]{{64}};;", rf"\g<1>{h};;", old); s = s.replace(old, old2); old = old2
for f in ("eligibility.py", "rv4_research.py", "eligibility_run.sh", "convert_labels.py", "prune_rpc.py",
          "prune_rpc.sh", "legacy_prune.py"):                                  # new(): the incoming files
    h = hashlib.sha256((inc / f).read_bytes()).hexdigest()
    new2 = re.sub(rf"(  {re.escape(f)}\) echo )[0-9a-f]{{64}};;", rf"\g<1>{h};;", new); s = s.replace(new, new2); new = new2
p.write_text(s)
EOF
  CRON0=$(cat $SB/crontab)
}
inst() { PATH=$SB/bin:$PATH bash $SB/install.sh > $SB/out.txt 2>&1; echo $?; }
L() { echo $SB/home/rv4prod_records/install_disk178; }
olds() { for f in $FILES; do [ "$(cat $Q/$f)" = "x = 'old $f'" ] || return 1; done
         for f in $ADDED; do [ ! -e $Q/$f ] || return 1; done
         [ ! -e $SB/rl/legacy_prune.py ] && [ ! -e $SB/cron.d/rv4-legacy-prune ] && [ "$(cat $SB/crontab)" = "$CRON0" ]; }
news() { for f in $FILES $ADDED; do cmp -s $I/$f $Q/$f || return 1; done
         cmp -s $I/legacy_prune.py $SB/rl/legacy_prune.py && grep -q legacy_prune.py $SB/cron.d/rv4-legacy-prune \
           && grep -q prune_rpc.sh $SB/crontab && grep -q prune_csv $SB/crontab; }

echo "A: success"
setup; rc=$(inst)
check "exit 0, done, every file, the cron.d file and the crontab line" '[ "$rc" = 0 ] && [ -e $(L)/done ] && news'
rm -rf $SB

echo "B: a new file does not import -> every change undone"
T=$(mktemp -d); printf 'raise SystemExit(3)\n' > $T/rv4_research.py
setup $T/rv4_research.py; rc=$(inst); rm -rf $T
check "exit 1, restored.ok, the old state" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && olds && grep -q "do not import" $(L)/stopped.txt'
rm -rf $SB

echo "C: not the reviewed file -> STOP before any change"
setup; echo "# x" >> $I/prune_rpc.py; rc=$(inst)
check "exit 1, the old state, no mutation" '[ "$rc" = 1 ] && olds && [ ! -e $(L)/mutated ]'
rm -rf $SB

echo "D: an installed file is not the expected version -> STOP"
setup; echo "x = 'other'" > $Q/eligibility.py; rc=$(inst)
check "exit 1, no mutation" '[ "$rc" = 1 ] && [ ! -e $(L)/mutated ]'
rm -rf $SB

echo "E: a file changes during the lock wait -> STOP inside the lock"
setup; touch $SB/change_in_wait; rc=$(inst)
check "exit 1, nothing installed, stopped inside the lock" '[ "$rc" = 1 ] && [ ! -e $(L)/mutated ] && grep -q "inside the lock" $(L)/stopped.txt'
rm -rf $SB

echo "F: the lock is not obtained -> STOP"
setup; touch $SB/no_lock; rc=$(inst)
check "exit 1, the old state, nothing changed" '[ "$rc" = 1 ] && olds && grep -q "nothing changed" $SB/out.txt'
rm -rf $SB

echo "G: the locked phase is killed after its changes -> restored and verified by the parent"
setup; touch $SB/kill_child; rc=$(inst)
check "exit 1, the old state, restored.ok" '[ "$rc" = 1 ] && olds && [ -e $(L)/restored.ok ] && grep -q "without a verified restore" $(L)/stopped.txt'
rm -rf $SB

echo "H: die() is killed inside its restore -> the parent still restores and verifies"
T=$(mktemp -d); printf 'raise SystemExit(3)\n' > $T/rv4_research.py
setup $T/rv4_research.py; touch $SB/kill_in_restore; rc=$(inst); rm -rf $T
check "exit 1, the old state, restored.ok" '[ "$rc" = 1 ] && olds && [ -e $(L)/restored.ok ] && grep -q "without a verified restore" $(L)/stopped.txt'
rm -rf $SB

echo "I: a new file exists already -> STOP before any change"
setup; echo "x = 1" > $Q/prune_rpc.py; rc=$(inst)
check "exit 1, no mutation, the existing file untouched" '[ "$rc" = 1 ] && [ ! -e $(L)/mutated ] && [ "$(cat $Q/prune_rpc.py)" = "x = 1" ]'
rm -rf $SB

echo "J: the crontab write fails -> every change undone"
setup; touch $SB/crontab_fail; rc=$(inst)
check "exit 1, the old state, restored.ok" '[ "$rc" = 1 ] && olds && [ -e $(L)/restored.ok ] && grep -q "crontab line" $(L)/stopped.txt'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
