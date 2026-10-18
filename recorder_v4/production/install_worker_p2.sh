#!/bin/bash
# Worker patch 2 (QMS #146; QMS #144 R2-R4, DESIGN_QUALITY_OPS.md A7): installs segments_unit.py with segments at
# 300 MiB without swap and the guarded G10 swap trial, which stays OFF until OUT_DIR/G10_SWAP_TRIAL is written by hand
# (first the baseline phase, then the trial phase).  Only this file changes; no crontab, service or recorder change.
# Pinned by sha256; the file is backed up (validated) and recorded first; any failure restores it (install_g10
# pattern).  The heavy lock is held, so no batch runs meanwhile.  rollback_worker.sh still restores the pre-worker
# runner from install_worker's records.
# The workstation first copies the file into /home/ubuntu/rv4_worker_p2_incoming/.
# Run as: bash /home/ubuntu/rv4_worker_p2_incoming/install_worker_p2.sh
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_worker_p2_incoming; Q=/home/ubuntu/rv4_quality; L=/home/ubuntu/rv4prod_records/install_worker_p2
F=segments_unit.py; PIN=fe2450a6e08efb4f11431ea475e93ace016e38859bec2df36a3e81655436dabc
ts=$(date -u +%Y%m%dT%H%M%SZ)
if [ -e $L ]; then
  [ -e $L/restored.ok ] && [ ! -e $L/done ] || { echo "STOP: $L exists and is not a restored failed run" >&2; exit 1; }
  mv $L $L.failed_$ts || { echo "STOP: cannot move the failed run's records aside" >&2; exit 1; }
fi
mkdir -p -m 700 $L || exit 1
restore() { [ -e $L/$F.before ] && cp -p $L/$F.before $Q/$F.restore && mv -f $Q/$F.restore $Q/$F && date -u +%FT%TZ > $L/restored.ok; }
die() {
  echo "STOP: $*" >&2; echo "$*" >> $L/stopped.txt
  [ -e $L/mutated ] && { restore || true; }
  [ -e $L/mutated ] && { [ -e $L/restored.ok ] && echo "restored; a rerun may follow" >&2 || echo "RESTORE INCOMPLETE: see $L" >&2; }
  exit 1
}
trap 'die "interrupted by a signal"' INT TERM HUP
trap '[ -e $L/done ] || [ -e $L/stopped.txt ] || die "unexpected exit"' EXIT
[ "$(sha256sum $I/$F | cut -c1-64)" = "$PIN" ] || die "$F is not the reviewed file"
python3 -I -c "import ast, sys; ast.parse(open(sys.argv[1]).read())" $I/$F || die "syntax of $F"
[ -e $Q/$F ] && [ -e $L/../install_worker/done ] || die "the worker (install_worker.sh) is not installed"
exec 9> $Q/.heavy.lock && flock -w 3600 9 || die "the heavy lock (a validation or restore still runs after 1 h)"
cp -p $Q/$F $L/$F.tmp && cmp -s $Q/$F $L/$F.tmp && mv $L/$F.tmp $L/$F.before || die "backup of $F"
touch $L/mutated || die "record of $F"
install -m 644 $I/$F $Q/$F && cmp -s $I/$F $Q/$F || die "installing $F"
python3 -I -c "import sys; sys.path.insert(0, sys.argv[1]); import segments_unit as U; assert U.SEG_CAP_MIB == 300 and U.TRIAL_FLAG == 'G10_SWAP_TRIAL'" $Q || die "the new $F does not import"
date -u +%FT%TZ > $L/done
echo "worker patch 2 installed ($F; the swap trial is off until G10_SWAP_TRIAL is written); records in $L"
