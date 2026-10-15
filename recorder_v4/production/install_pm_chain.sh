#!/bin/bash
# Install the hourly Polymarket chain check (DESIGN_PM_CHAIN.md revision 3; QMS #122r3, #123): pm_chain_check.py and
# pm_chain_hourly.sh into /home/ubuntu/rv4_quality and one cron line (:40).  Nothing else is changed: no service, no
# raw data.  The two files are pinned by sha256 below; the crontab is changed as in install_aux_7.sh (QMS #118r3): the
# new table is built from a verified backup, checked to keep every existing line plus exactly one new line, installed
# and read back; any failure puts back the files and the table.
# The workstation first copies the two files into /home/ubuntu/rv4_pmchain_incoming/.
# Run as: bash /home/ubuntu/rv4_pmchain_incoming/install_pm_chain.sh
set -u -o pipefail
I=/home/ubuntu/rv4_pmchain_incoming; Q=/home/ubuntu/rv4_quality; L=/home/ubuntu/rv4prod_records/install_pm_chain
CRON="40 * * * * $Q/pm_chain_hourly.sh >> $Q/pm_chain_hourly.log 2>&1"
SHA_CHECK=4bfb8afba564cd4f34a3d280f9ef25c806912916c9f685aea793b1d381b65632
SHA_HOURLY=42bdea730187fa65ea3984db4fe85b8ef32bca567bb83e61a33170a6692c07d6
[ ! -e $L ] || { echo "STOP: $L exists (run once)" >&2; exit 1; }
mkdir -p -m 700 $L || exit 1
added=""
die() {
  echo "STOP: $*" >&2; echo "$*" >> $L/stopped.txt
  for f in $added; do [ ! -e $Q/$f ] || mv $Q/$f $L/$f.added_by_run; done
  [ ! -e $L/crontab.before ] || [ ! -e $L/crontab.changed ] || crontab $L/crontab.before \
    || echo "RESTORE INCOMPLETE: crontab" >&2
  exit 1
}
trap 'die "interrupted by a signal"' INT TERM HUP
[ "$(sha256sum $I/pm_chain_check.py | cut -c1-64)" = "$SHA_CHECK" ] || die "pm_chain_check.py is not the reviewed file"
[ "$(sha256sum $I/pm_chain_hourly.sh | cut -c1-64)" = "$SHA_HOURLY" ] || die "pm_chain_hourly.sh is not the reviewed file"
python3 -I -c "import ast, sys; ast.parse(open(sys.argv[1]).read())" $I/pm_chain_check.py && bash -n $I/pm_chain_hourly.sh \
  || die "syntax"
for f in pm_chain_check.py pm_chain_hourly.sh; do [ ! -e $Q/$f ] || die "$Q/$f exists"; done
added="pm_chain_check.py"                     # recorded BEFORE each install: a partial copy is moved aside too
install -m 644 $I/pm_chain_check.py $Q/pm_chain_check.py || die "install pm_chain_check.py"
added="$added pm_chain_hourly.sh"
install -m 755 $I/pm_chain_hourly.sh $Q/pm_chain_hourly.sh || die "install pm_chain_hourly.sh"
crontab -l > $L/crontab.tmp && crontab -l | cmp -s - $L/crontab.tmp && mv $L/crontab.tmp $L/crontab.before \
  || die "crontab backup"
(grep -vxF "$CRON" $L/crontab.before; [ $? -le 1 ] || exit 1; echo "$CRON") > $L/crontab.new || die "cron candidate"
cmp -s <(grep -vxF "$CRON" $L/crontab.before) <(grep -vxF "$CRON" $L/crontab.new) \
  && [ "$(grep -cxF "$CRON" $L/crontab.new)" = 1 ] || die "cron candidate does not keep every existing line"
touch $L/crontab.changed && [ -e $L/crontab.changed ] || die "rollback marker"   # QMS #123 R5: before any change
crontab $L/crontab.new || die "cron install"
crontab -l | cmp -s - $L/crontab.new || die "installed crontab differs from the candidate"
date -u +%FT%TZ > $L/done
echo "pm_chain check installed (cron :40); records in $L"
