#!/bin/bash
# Worker patch 1 (QMS #140): installs segments_hourly.sh with the pipe-free hour check (under pipefail, "ls | grep -q"
# failed at random with SIGPIPE and skipped hours that have chunks).  Only this file changes; no crontab, service or
# recorder change.  Pinned by sha256; the file is backed up (validated) and recorded first; any failure restores it
# (install_g10 pattern).  The heavy lock is held, so no batch runs meanwhile.  rollback_worker.sh still restores the
# pre-worker runner from install_worker's records.
# The workstation first copies the file into /home/ubuntu/rv4_worker_p1_incoming/.
# Run as: bash /home/ubuntu/rv4_worker_p1_incoming/install_worker_p1.sh
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_worker_p1_incoming; Q=/home/ubuntu/rv4_quality; L=/home/ubuntu/rv4prod_records/install_worker_p1
F=segments_hourly.sh; PIN=3363e1ee23cd7cb95f0775518671f4ef01aeb8a68203a4701068db5bfa02b09b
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
bash -n $I/$F || die "syntax of $F"
[ -e $Q/$F ] && [ -e $L/../install_worker/done ] || die "the worker (install_worker.sh) is not installed"
exec 9> $Q/.heavy.lock && flock -w 3600 9 || die "the heavy lock (a validation or restore still runs after 1 h)"
cp -p $Q/$F $L/$F.tmp && cmp -s $Q/$F $L/$F.tmp && mv $L/$F.tmp $L/$F.before || die "backup of $F"
touch $L/mutated || die "record of $F"
install -m 755 $I/$F $Q/$F && cmp -s $I/$F $Q/$F || die "installing $F"
date -u +%FT%TZ > $L/done
echo "worker patch 1 installed ($F); records in $L"
