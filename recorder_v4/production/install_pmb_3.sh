#!/bin/bash
# Stage 3 of rev 7 (DESIGN_PMB_STAGE3.md; QMS #124): the nightly sync gains the backup's reference uploads, and
# pmb_stage3.sh (02:15 UTC) runs the remote rebuild and the prune.  Deletion stays DISABLED (dry run) until
# /home/ubuntu/rv4_quality/pmb_stage3/ENABLE_DELETION is created by hand after the design's gates pass.  No service is
# restarted; the main recorder and the aux process are not touched.
# Files pinned by sha256 below.  Each change is backed up (validated) and recorded before it is made; any failure
# undoes exactly the recorded changes (install_aux_7 / install_pmb_2 pattern, QMS #118r3, #121r2); the crontab is
# built from the verified backup and read back.  A rerun after a restored failure moves the records aside.
# The workstation first copies the three files into /home/ubuntu/rv4_pmb3_incoming/.
# Run as: bash /home/ubuntu/rv4_pmb3_incoming/install_pmb_3.sh
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_pmb3_incoming; Q=/home/ubuntu/rv4_quality; L=/home/ubuntu/rv4prod_records/install_pmb_3
G=/home/ubuntu/.config/gdrive/sync_rv4raw.sh; P=/usr/local/lib/rv4prod/pmb_stage3.py
CRON="15 2 * * * $Q/pmb_stage3.sh >> $Q/pmb_stage3.log 2>&1"
SHA_SYNC=2c1cdf7a4a3cbf46675bd45c1a20d2446a07778860149819c71c10ffcfbbae31
SHA_PY=935d35761450de13c0d08fd2334a8c83b5263989707f9791a5fc8d40bb4e2f3d
SHA_SH=399b140a975748a9225dc53bab041d11ee15b6cafc7ce705c0d9884077f9b4b1
ts=$(date -u +%Y%m%dT%H%M%SZ)
if [ -e $L ]; then
  [ -e $L/restored.ok ] && [ ! -e $L/done ] || { echo "STOP: $L exists and is not a restored failed run" >&2; exit 1; }
  mv $L $L.failed_$ts || { echo "STOP: cannot move the failed run's records aside" >&2; exit 1; }
fi
mkdir -p -m 700 $L || exit 1
target() { case $1 in sync) echo $G;; stage3py) echo $P;; stage3sh) echo $Q/pmb_stage3.sh;; esac; }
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
[ "$(sha256sum $I/sync_rv4raw.sh | cut -c1-64)" = "$SHA_SYNC" ] || die "sync_rv4raw.sh is not the reviewed file"
[ "$(sha256sum $I/pmb_stage3.py | cut -c1-64)" = "$SHA_PY" ] || die "pmb_stage3.py is not the reviewed file"
[ "$(sha256sum $I/pmb_stage3.sh | cut -c1-64)" = "$SHA_SH" ] || die "pmb_stage3.sh is not the reviewed file"
python3 -I -c "import ast, sys; ast.parse(open(sys.argv[1]).read())" $I/pmb_stage3.py \
  && bash -n $I/sync_rv4raw.sh && bash -n $I/pmb_stage3.sh || die "syntax"
sudo test -e /usr/local/lib/rv4prod/pmb_ref.py || die "pmb_ref.py (stage 2) is not installed"
[ -e $Q/pmb_stage3/ENABLE_DELETION ] && die "ENABLE_DELETION exists before stage 3 is installed"
change sync; install -m "$(stat -c %a $G)" $I/sync_rv4raw.sh $G.new && mv $G.new $G || die "sync script"
change stage3py; sudo install -m 644 -o root -g root $I/pmb_stage3.py $P || die "pmb_stage3.py"
change stage3sh; install -m 755 $I/pmb_stage3.sh $Q/pmb_stage3.sh || die "pmb_stage3.sh"
mkdir -p $Q/pmb_stage3/results || die "results directory"
sudo -n -u ubuntu python3 -I $P uploads /srv/rv4prod/raw/second > $L/uploads_now.txt || die "the uploads listing fails"
change crontab
(grep -vxF "$CRON" $L/crontab.before; [ $? -le 1 ] || exit 1; echo "$CRON") > $L/crontab.new || die "cron candidate"
cmp -s <(grep -vxF "$CRON" $L/crontab.before) <(grep -vxF "$CRON" $L/crontab.new) \
  && [ "$(grep -cxF "$CRON" $L/crontab.new)" = 1 ] || die "cron candidate does not keep every existing line"
crontab $L/crontab.new || die "cron install"
crontab -l | cmp -s - $L/crontab.new || die "installed crontab differs from the candidate"
date -u +%FT%TZ > $L/done
echo "stage 3 installed (deletion DISABLED until $Q/pmb_stage3/ENABLE_DELETION); $(wc -l < $L/uploads_now.txt) backup files listed for upload; records in $L"
