#!/bin/bash
# Restore test (DESIGN_RESTORE.md revision 1; QMS #127r1): the nightly sync seals every past UTC day before its local
# cleanup (rv4_seal.py) and uploads the seals; restore_test.py / restore_test.sh run a supervised restore from Drive by
# hand; pmb_stage3.py gains the shared supervisor and the --canary prune; pmb_ref.rebuild gains its per-line hook; the
# hourly chain job writes each day's coverage labels (pm_chain_coverage.py).  No cron line, no service and no deletion
# setting changes; the main recorder and the aux process are not touched.
# Files pinned by sha256 below.  Each change is backed up (validated) and recorded before it is made; any failure undoes
# exactly the recorded changes (install_pmb_3 pattern).  The sync lock (shared with pmb_stage3.sh) and the chain check's
# lock are held throughout, so neither job runs while its files change.  A rerun after a restored failure moves the
# records aside.  The workstation first copies the files into /home/ubuntu/rv4_restore_incoming/.
# Run as: bash /home/ubuntu/rv4_restore_incoming/install_restore.sh
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_restore_incoming; Q=/home/ubuntu/rv4_quality; L=/home/ubuntu/rv4prod_records/install_restore
G=/home/ubuntu/.config/gdrive/sync_rv4raw.sh; LIB=/usr/local/lib/rv4prod; RAW=/srv/rv4prod/raw
FILES="sync_rv4raw.sh rv4_seal.py restore_test.py pmb_stage3.py pmb_ref.py restore_test.sh pm_chain_coverage.py pm_chain_hourly.sh"
pin() { case $1 in
  sync_rv4raw.sh) echo 1b49dcc8578019953a176f57888ffc20cd4f90bf8c828eed3ddbbbc51b87855c;; rv4_seal.py) echo 197cd7ff4d6cdc034599d9d4297d8ed1b00e4d29627bd58038f6c543ab76615f;; restore_test.py) echo b2e7a9c33326ac0d5a27c93d39d7e419bdda9e1df9bded8bb7b0d4e8c77d70bb;;
  pmb_stage3.py) echo 62c951de1e42d55c1b9f1342100c0bf5b5335d1e016d0ca9519d5177278a56da;; pmb_ref.py) echo 892c36b6262a956a6ffa21ceb5ea4df0c7670f889d0ac431776476290e7be902;; restore_test.sh) echo aeecd6744ef6b3448ce68df6a8e6f926baff7c216274004d45e51c60c1ee7f58;;
  pm_chain_coverage.py) echo af44b729c4218bcc3cd4bd0b0c24a76eae77fd450152f5097ac8a6de6c34f1aa;; pm_chain_hourly.sh) echo a31050ab87ea538ae219f932005a53c0ad7559557e508ec8f339728eee8a1c7c;; esac; }
target() { case $1 in sync_rv4raw.sh) echo $G;; rv4_seal.py|restore_test.py|pmb_stage3.py|pmb_ref.py) echo $LIB/$1;;
  *) echo $Q/$1;; esac; }
ts=$(date -u +%Y%m%dT%H%M%SZ)
if [ -e $L ]; then
  [ -e $L/restored.ok ] && [ ! -e $L/done ] || { echo "STOP: $L exists and is not a restored failed run" >&2; exit 1; }
  mv $L $L.failed_$ts || { echo "STOP: cannot move the failed run's records aside" >&2; exit 1; }
fi
mkdir -p -m 700 $L || exit 1
backup() {
  local t; t=$(target $1)
  if sudo test -e $t; then sudo cp -p $t $L/$1.tmp && sudo cmp -s $t $L/$1.tmp && sudo mv $L/$1.tmp $L/$1.before
  else touch $L/$1.absent; fi
}
change() { backup $1 || die "backup of $1"; echo $1 >> $L/mutated || die "record of $1"; }
restore() {
  local ok=1 n t
  if [ -e $L/mutated ]; then
    for n in $(tac $L/mutated); do
      t=$(target $n)
      if [ -e $L/$n.before ]; then sudo cp -p $L/$n.before $t.restore && sudo mv -f $t.restore $t || ok=0
      elif [ -e $L/$n.absent ]; then ! sudo test -e $t || sudo mv $t $L/$n.added_by_run || ok=0
      else ok=0; fi
    done
  fi
  [ $ok = 1 ] && date -u +%FT%TZ > $L/restored.ok
}
die() {
  echo "STOP: $*" >&2; echo "$*" >> $L/stopped.txt
  restore || true
  [ -e $L/restored.ok ] && echo "restored; a rerun may follow" >&2 || echo "RESTORE INCOMPLETE: see $L" >&2
  exit 1
}
trap 'die "interrupted by a signal"' INT TERM HUP     # handled exits only (not SIGKILL or a host failure)
trap '[ -e $L/done ] || [ -e $L/stopped.txt ] || die "unexpected exit"' EXIT
for f in $FILES; do
  [ "$(sha256sum $I/$f | cut -c1-64)" = "$(pin $f)" ] || die "$f is not the reviewed file"
  case $f in *.py) python3 -I -c "import ast, sys; ast.parse(open(sys.argv[1]).read())" $I/$f;; *) bash -n $I/$f;; esac \
    || die "syntax of $f"
done
[ -e $Q/pmb_stage3/ENABLE_DELETION ] && die "ENABLE_DELETION exists (it must not before the restore gates pass)"
exec 8> /home/ubuntu/.config/gdrive/sync_rv4raw.lock && flock -w 1800 8 || die "the sync lock: a sync or stage 3 still runs"
exec 7> $Q/.pm_chain.lock && flock -w 900 7 || die "the chain check's lock"
for f in $FILES; do
  t=$(target $f)
  change $f
  case $f in
    sync_rv4raw.sh) install -m "$(stat -c %a $G)" $I/$f $G.new && mv $G.new $G;;
    rv4_seal.py|restore_test.py|pmb_stage3.py|pmb_ref.py) sudo install -m 644 -o root -g root $I/$f $t;;
    *.py) install -m 644 $I/$f $t;;
    *) install -m 755 $I/$f $t;;
  esac || die "installing $f"
done
mkdir -p $Q/seal $Q/restore || die "directories"
python3 -I $LIB/pmb_stage3.py uploads $RAW/second > $L/uploads_now.txt || die "the uploads listing fails"
python3 -I -c "import sys; sys.path.insert(0, sys.argv[1]); import restore_test, rv4_seal, pmb_stage3, pmb_ref" $LIB \
  || die "the library does not import"
python3 -I -c "import sys; sys.path.insert(0, sys.argv[1]); import pm_chain_coverage" $Q || die "coverage does not import"
T=$(mktemp -d) || die "mktemp"
python3 -I $LIB/rv4_seal.py $RAW dev $T --day "$(date -u -d yesterday +%Y%m%d)" > $L/seal_trial.txt 2>&1; rc=$?
rm -rf "$T"
[ $rc = 0 ] || die "the seal trial (into a temporary directory) failed: $(head -c 300 $L/seal_trial.txt)"
date -u +%FT%TZ > $L/done
echo "restore stage installed; seal trial: $(head -c 300 $L/seal_trial.txt); records in $L"
