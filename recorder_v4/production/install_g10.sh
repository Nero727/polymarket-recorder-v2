#!/bin/bash
# G10 on the t3.small (DESIGN_QUALITY_OPS.md A5; QMS #133 APPROVE WITH CHANGES R1, R2): installs segments_unit.py (G10 stage,
# memory admission, pressure stop, fallback flag), segments_hourly.sh (passes --g10) and g10_bound.py (the approved
# quality-pipeline tool, byte-identical) into /home/ubuntu/rv4_quality.  No cron, service or recorder change.
# Files pinned by sha256; each change is backed up (validated) and recorded first; any failure undoes exactly the recorded
# changes (install_quality pattern).  The heavy lock is held while the files change, so no validation runs meanwhile.
# The workstation first copies the files into /home/ubuntu/rv4_g10_incoming/.
# Run as: bash /home/ubuntu/rv4_g10_incoming/install_g10.sh
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_g10_incoming; Q=/home/ubuntu/rv4_quality; L=/home/ubuntu/rv4prod_records/install_g10
FILES="segments_unit.py segments_hourly.sh g10_bound.py"
pin() { case $1 in
  segments_unit.py) echo b6889b54ae99c0055dc431b53a8566b3bab8937a38909c1942aab02262aa3df8;; segments_hourly.sh) echo 43d650798873f3872bfc5f27c3f5cfbe9cee21dea0c366aa1634dbeb6273ec2a;; g10_bound.py) echo 83f85d86f14c66534100e7976d3dbb802808c37f526152e14d06134daaa982b7;; esac; }
ts=$(date -u +%Y%m%dT%H%M%SZ)
if [ -e $L ]; then
  [ -e $L/restored.ok ] && [ ! -e $L/done ] || { echo "STOP: $L exists and is not a restored failed run" >&2; exit 1; }
  mv $L $L.failed_$ts || { echo "STOP: cannot move the failed run's records aside" >&2; exit 1; }
fi
mkdir -p -m 700 $L || exit 1
backup() {
  if [ -e $Q/$1 ]; then cp -p $Q/$1 $L/$1.tmp && cmp -s $Q/$1 $L/$1.tmp && mv $L/$1.tmp $L/$1.before
  else touch $L/$1.absent; fi
}
change() { backup $1 || die "backup of $1"; echo $1 >> $L/mutated || die "record of $1"; }
restore() {
  local ok=1 n
  if [ -e $L/mutated ]; then
    for n in $(tac $L/mutated); do
      if [ -e $L/$n.before ]; then cp -p $L/$n.before $Q/$n.restore && mv -f $Q/$n.restore $Q/$n || ok=0
      elif [ -e $L/$n.absent ]; then [ ! -e $Q/$n ] || mv $Q/$n $L/$n.added_by_run || ok=0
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
trap 'die "interrupted by a signal"' INT TERM HUP
trap '[ -e $L/done ] || [ -e $L/stopped.txt ] || die "unexpected exit"' EXIT
for f in $FILES; do
  [ "$(sha256sum $I/$f | cut -c1-64)" = "$(pin $f)" ] || die "$f is not the reviewed file"
  case $f in *.py) python3 -I -c "import ast, sys; ast.parse(open(sys.argv[1]).read())" $I/$f;; *) bash -n $I/$f;; esac \
    || die "syntax of $f"
done
[ -e $Q/segments.py ] || die "segments.py (the approved part-1 tool) is missing"
exec 9> $Q/.heavy.lock && flock -w 3600 9 || die "the heavy lock (a validation or restore still runs after 1 h)"
for f in $FILES; do
  change $f
  case $f in *.py) install -m 644 $I/$f $Q/$f;; *) install -m 755 $I/$f $Q/$f;; esac || die "installing $f"
done
python3 -I -c "import sys; sys.path.insert(0, sys.argv[1]); import segments_unit, g10_bound" $Q || die "the tools do not import"
python3 -I -c "import sys; sys.path.insert(0, sys.argv[1]); import segments_unit as U; print(U.Memory().need(U.G10_CAP_MIB))" $Q \
  > $L/admission_now.txt 2>&1 || die "the memory reading fails: $(head -c 300 $L/admission_now.txt)"
date -u +%FT%TZ > $L/done
echo "G10 stage installed; admission now: $(cat $L/admission_now.txt); records in $L"
