#!/bin/bash
# Aux memory watch (QMS #144 R1; DESIGN_QUALITY_OPS.md A7): installs aux_mem_watch.py (root-owned, in
# /usr/local/lib/rv4prod), runs it once (the baseline: no record, and a restart only if the aux process is already past
# the threshold), then adds the root cron file /etc/cron.d/rv4-aux-mem-watch (every 5 min at minutes 2, 7, ...).
# No recorder unit, limit or service file changes; both recorders keep swap off.  Pinned by sha256; every change is
# recorded first and any failure undoes exactly the recorded changes (install_f12 pattern).
# The workstation first copies aux_mem_watch.py and this file into /home/ubuntu/rv4_auxwatch_incoming/.
# Run as: bash /home/ubuntu/rv4_auxwatch_incoming/install_aux_watch.sh
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_auxwatch_incoming; LIB=/usr/local/lib/rv4prod; CRONF=/etc/cron.d/rv4-aux-mem-watch
STATE=/var/lib/rv4_auxwatch; L=/home/ubuntu/rv4prod_records/install_aux_watch
F=aux_mem_watch.py; PIN=a043fb0a8c79cf5c845220075a6c3962b397beba8fc3f5f558de3297c33ca40f
CRON="2-59/5 * * * * root /usr/bin/python3 -I $LIB/$F >> /var/log/rv4_aux_mem_watch.log 2>&1"
ts=$(date -u +%Y%m%dT%H%M%SZ)
if [ -e $L ]; then
  [ -e $L/restored.ok ] && [ ! -e $L/done ] || { echo "STOP: $L exists and is not a restored failed run" >&2; exit 1; }
  mv $L $L.failed_$ts || { echo "STOP: cannot move the failed run's records aside" >&2; exit 1; }
fi
mkdir -p -m 700 $L || exit 1
restore() {
  local ok=1 n
  if [ -e $L/mutated ]; then
    for n in $(tac $L/mutated); do
      case $n in
        lib) sudo -n rm -f $LIB/$F || ok=0;;
        cron) sudo -n rm -f $CRONF || ok=0;;
        state) [ ! -e $STATE ] || sudo -n mv $STATE $L/state.added_by_run || ok=0;;
      esac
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
trap 'die "interrupted by a signal"' INT TERM HUP
trap '[ -e $L/done ] || [ -e $L/stopped.txt ] || die "unexpected exit"' EXIT
[ "$(sha256sum $I/$F | cut -c1-64)" = "$PIN" ] || die "$F is not the reviewed file"
python3 -I -c "import ast, sys; ast.parse(open(sys.argv[1]).read())" $I/$F || die "syntax of $F"
[ -d $LIB ] || die "$LIB is missing"
[ ! -e $LIB/$F ] && [ ! -e $CRONF ] && [ ! -e $STATE ] || die "a previous aux watch is present (file, cron or state)"
systemctl cat recorder_v4_aux.service > /dev/null 2>&1 || die "the aux unit is not installed"
echo lib >> $L/mutated || die "record of the file"
sudo -n install -m 644 -o root -g root $I/$F $LIB/$F && cmp -s $I/$F $LIB/$F || die "installing $F"
echo state >> $L/mutated || die "record of the state"
sudo -n python3 -I $LIB/$F > $L/baseline.out 2>&1 || die "the baseline run failed: $(tail -1 $L/baseline.out)"
sudo -n test -e $STATE/state.json || die "the baseline run wrote no state"
echo cron >> $L/mutated || die "record of the cron file"
printf '# rv4: aux memory watch (QMS #144 R1)\n%s\n' "$CRON" > $L/cron.new || die "preparing the cron file"
sudo -n install -m 644 -o root -g root $L/cron.new $CRONF && cmp -s $L/cron.new $CRONF || die "installing the cron file"
date -u +%FT%TZ > $L/done
echo "aux memory watch installed (every 5 min); baseline: $(tail -1 $L/baseline.out); records in $L"
