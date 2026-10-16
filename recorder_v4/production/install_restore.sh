#!/bin/bash
# Restore test (DESIGN_RESTORE.md revision 1; QMS #127r1, #128): the nightly sync seals every unsealed past UTC day
# before its local cleanup (rv4_seal.py, seals in /var/lib/rv4_seal, uploaded) and deletes a chunk only when its day's
# seal is on Drive; restore_test.py / restore_test.sh run a supervised restore from Drive by hand; pmb_stage3.py gains the
# shared supervisor, the --canary prune and the same seal gate (pmb_stage3.sh passes --seals); pmb_ref.rebuild gains its
# per-line hook; the hourly chain job writes each day's coverage labels (pm_chain_coverage.py).  No cron line, no
# service and no deletion setting changes; the main recorder and the aux process are not touched.
# Files pinned by sha256 below.  Each change is backed up (validated) and recorded before it is made; any failure undoes
# exactly the recorded changes (install_pmb_3 pattern).  The sync lock (shared with pmb_stage3.sh) and the chain check's
# lock are held throughout, so neither job runs while its files change.  A rerun after a restored failure moves the
# records aside.  The workstation first copies the files into /home/ubuntu/rv4_restore_incoming/.
# Run as: bash /home/ubuntu/rv4_restore_incoming/install_restore.sh
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_restore_incoming; Q=/home/ubuntu/rv4_quality; L=/home/ubuntu/rv4prod_records/install_restore
G=/home/ubuntu/.config/gdrive/sync_rv4raw.sh; LIB=/usr/local/lib/rv4prod; RAW=/srv/rv4prod/raw
FILES="sync_rv4raw.sh rv4_seal.py restore_test.py pmb_stage3.py pmb_ref.py restore_test.sh pm_chain_coverage.py pm_chain_hourly.sh pmb_stage3.sh"
SEALDIR=/var/lib/rv4_seal
pin() { case $1 in
  sync_rv4raw.sh) echo 1e90f4ebfbb55a3e9c1bfaa9feb04771e89b62947ee16f5cfe3c782d0c393266;; rv4_seal.py) echo 97e5efe98d492c08269d1480a44dc7ba1123b9bc9fbbc1990af60aa8d1d7a431;; restore_test.py) echo 2f0a0f9ab0cea85689b6652d6f3be0da94343176013aa336291d4bf21a6abac0;;
  pmb_stage3.py) echo 8147d3686c5781a5b9326496ad5229bf017f0f103716e3410cee55da1323d0ab;; pmb_ref.py) echo 892c36b6262a956a6ffa21ceb5ea4df0c7670f889d0ac431776476290e7be902;; restore_test.sh) echo aeecd6744ef6b3448ce68df6a8e6f926baff7c216274004d45e51c60c1ee7f58;;
  pm_chain_coverage.py) echo af44b729c4218bcc3cd4bd0b0c24a76eae77fd450152f5097ac8a6de6c34f1aa;; pm_chain_hourly.sh) echo a31050ab87ea538ae219f932005a53c0ad7559557e508ec8f339728eee8a1c7c;; pmb_stage3.sh) echo 1211806bbe4f4d1f93172de57bba2854e99e3c01d4fe49edeaac40a7f5e492d7;;
  esac; }
target() { case $1 in sync_rv4raw.sh) echo $G;; rv4_seal.py|restore_test.py|pmb_stage3.py|pmb_ref.py) echo $LIB/$1;;
  sealdir) echo $SEALDIR;; *) echo $Q/$1;; esac; }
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
if [ ! -d $SEALDIR ]; then                               # the seals: written by ubuntu, read by the capture user
  change sealdir; sudo install -d -o ubuntu -g ubuntu -m 755 $SEALDIR || die "the seal directory"
fi
mkdir -p $Q/restore || die "directories"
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
