#!/bin/bash
# Quality operations (DESIGN_QUALITY_OPS.md; QMS #129 design APPROVE WITH CHANGES R1-R6): hourly book validation
# (segments_unit.py / segments_hourly.sh, :50), hourly coverage and provenance (coverage.py / coverage_hourly.sh, :12),
# chain-recovered settlements after each chain check (chain_recovered.py in pm_chain_hourly.sh), the capture span in the
# chain check and its coverage labels, the monthly restore (restore_monthly.sh, the 3rd 03:30), the shared heavy lock
# in restore_test.sh and the partial label in restore_test.py, and a daily root extract of the watchdog's chrony lines
# (health_chrony.sh, /etc/cron.d/rv4-health-chrony, 00:20).  The approved segments.py already on the box is checked
# against its pin, not replaced.  No service changes; the recorders, the sync and stage 3 are not touched.
# Files pinned by sha256.  Each change is backed up (validated) and recorded before it is made; any failure undoes
# exactly the recorded changes (install_pmb_3 / install_restore pattern); the crontab is built from the verified backup
# and read back.  The chain check's lock is held while its files change.  A rerun after a restored failure moves the
# records aside.  The workstation first copies the files into /home/ubuntu/rv4_quality_incoming/.
# Run as: bash /home/ubuntu/rv4_quality_incoming/install_quality.sh
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_quality_incoming; Q=/home/ubuntu/rv4_quality; L=/home/ubuntu/rv4prod_records/install_quality
LIB=/usr/local/lib/rv4prod; CRONF=/etc/cron.d/rv4-health-chrony
FILES="coverage.py coverage_hourly.sh chain_recovered.py segments_unit.py segments_hourly.sh restore_monthly.sh pm_chain_check.py pm_chain_coverage.py pm_chain_hourly.sh restore_test.sh restore_test.py health_chrony.sh"
SEGMENTS_PIN=81dda7c12bab2ade2e80b6d8e39e5aee48490424bfa8e26d7dcc8ddeaf12dea7
CRON1="50 * * * * $Q/segments_hourly.sh >> $Q/segments_hourly.log 2>&1"
CRON2="12 * * * * $Q/coverage_hourly.sh >> $Q/coverage_hourly.log 2>&1"
CRON3="30 3 3 * * $Q/restore_monthly.sh >> $Q/restore.log 2>&1"
ROOTCRON="20 0 * * * root $LIB/health_chrony.sh >> /var/log/rv4_health_chrony.log 2>&1"
pin() { case $1 in
  coverage.py) echo c2c1d6638b8f4c40cb7c2fb9e34c02c76712870153cad6085fe55376e4fc7775;; coverage_hourly.sh) echo 041be6cc1f50e6e213b615b19e464171d5e71d2172f699bf6bcecd21132a7e22;; chain_recovered.py) echo 1b49b7c4413674780d771853afb4ba24ced36d10d798ec441f1e9243beb85b6a;;
  segments_unit.py) echo 02097fe420949d94fecc1f8e79d0ac44ef3e0bcd6ec9fad01ec925c2745ea89b;; segments_hourly.sh) echo 938fa82ae3500ab95ca9e8018454f660a0092380f2fe10255f3b7d1c179e4202;; restore_monthly.sh) echo 795e3477733f2cb4f9bc5db8a5d23f6a68fd2aacf0e22e57a983ef791883d4e2;;
  pm_chain_check.py) echo 1142f19232daa704276ada57a0827cc2e7401237634e6088b5c76fcd83df0550;; pm_chain_coverage.py) echo a656fbb54fa06d2cff8e0dcd781fab0309411c04e416ac106ccf87bd7da7cc63;; pm_chain_hourly.sh) echo bfac078f76061d7fc94b5bc13d9d8a1905c57ebc95239045ae4ef6546089d033;;
  restore_test.sh) echo 43c76e3ab376ef6767344ce715b7f13651b7f70823581b84383f747e95fd9cc5;; restore_test.py) echo 13c4d00c5e388d93ce0372d07c8a18cdb73f5667c60332e7ce10981c27443da2;; health_chrony.sh) echo 275b2d6f2034330d289fe9a14df14d9c74f816b9df193ea653914b9445255616;;
  esac; }
target() { case $1 in restore_test.py|health_chrony.sh) echo $LIB/$1;; rootcron) echo $CRONF;; *) echo $Q/$1;; esac; }
ts=$(date -u +%Y%m%dT%H%M%SZ)
if [ -e $L ]; then
  [ -e $L/restored.ok ] && [ ! -e $L/done ] || { echo "STOP: $L exists and is not a restored failed run" >&2; exit 1; }
  mv $L $L.failed_$ts || { echo "STOP: cannot move the failed run's records aside" >&2; exit 1; }
fi
mkdir -p -m 700 $L || exit 1
backup() {
  if [ $1 = crontab ]; then
    crontab -l > $L/crontab.tmp && crontab -l | cmp -s - $L/crontab.tmp && mv $L/crontab.tmp $L/crontab.before
    return
  fi
  local t; t=$(target $1)
  if sudo test -e $t; then sudo cp -p $t $L/$1.tmp && sudo cmp -s $t $L/$1.tmp && sudo mv $L/$1.tmp $L/$1.before
  else touch $L/$1.absent; fi
}
change() { backup $1 || die "backup of $1"; echo $1 >> $L/mutated || die "record of $1"; }
restore() {
  local ok=1 n t
  if [ -e $L/mutated ]; then
    for n in $(tac $L/mutated); do
      if [ $n = crontab ]; then [ -e $L/crontab.before ] && crontab $L/crontab.before || ok=0; continue; fi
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
[ "$(sha256sum $Q/segments.py 2>/dev/null | cut -c1-64)" = "$SEGMENTS_PIN" ] || die "segments.py on the box is not the approved part-1 tool"
[ -d /home/ubuntu/rv4_7b ] && [ -e /home/ubuntu/rv4_7b/raw_replay.py ] || die "the package directory for segments.py is missing"
exec 7> $Q/.pm_chain.lock && flock -w 900 7 || die "the chain check's lock"
for f in $FILES; do
  t=$(target $f)
  change $f
  case $f in
    restore_test.py) sudo install -m 644 -o root -g root $I/$f $t;;
    health_chrony.sh) sudo install -m 755 -o root -g root $I/$f $t;;
    *.py) install -m 644 $I/$f $t;;
    *) install -m 755 $I/$f $t;;
  esac || die "installing $f"
done
change rootcron
printf '# rv4: daily chrony extract of the watchdog health log (QMS #129 B)\n%s\n' "$ROOTCRON" > $L/rootcron.new \
  && sudo install -m 644 -o root -g root $L/rootcron.new $CRONF || die "root cron file"
mkdir -p $Q/coverage $Q/segments $Q/chain_recovered || die "directories"
python3 -I -c "import sys; sys.path.insert(0, sys.argv[1]); import coverage, chain_recovered, segments_unit, pm_chain_check, pm_chain_coverage" $Q \
  || die "the quality tools do not import"
python3 -I -c "import sys; sys.path.insert(0, sys.argv[1]); import restore_test" $LIB || die "restore_test does not import"
change crontab
(grep -vxF -e "$CRON1" -e "$CRON2" -e "$CRON3" $L/crontab.before; [ $? -le 1 ] || exit 1; echo "$CRON1"; echo "$CRON2"; echo "$CRON3") \
  > $L/crontab.new || die "cron candidate"
cmp -s <(grep -vxF -e "$CRON1" -e "$CRON2" -e "$CRON3" $L/crontab.before) <(grep -vxF -e "$CRON1" -e "$CRON2" -e "$CRON3" $L/crontab.new) \
  && [ "$(grep -cxF -e "$CRON1" -e "$CRON2" -e "$CRON3" $L/crontab.new)" = 3 ] || die "cron candidate does not keep every existing line"
crontab $L/crontab.new || die "cron install"
crontab -l | cmp -s - $L/crontab.new || die "installed crontab differs from the candidate"
date -u +%FT%TZ > $L/done
echo "quality operations installed (segments :50 outside 00-02 UTC, coverage :12, chain_recovered after each chain check, monthly restore the 3rd 03:30, chrony extract 00:20 root); records in $L"
