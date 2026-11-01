#!/bin/bash
# L and G (DESIGN_SOAK.md, QMS #180r1): installs stop_evidence.py into /usr/local/lib/rv4prod, beside session_boot.py
# (which it imports for the attribution rule), and /etc/cron.d/rv4-stop-evidence (root, every minute).  Every run
# observes the two recorder units (L) and collects and gates each recorder stop after the installation (G).  It never
# acts on a unit by itself; only `--restart`/`--stop`, called by the reviewed tools (install_main_rev7.sh, E3, RZ), do.
# State: /var/lib/rv4_stopev (installed_at, lifecycle_<day>.jsonl, state.json).  Records:
# /home/ubuntu/rv4prod_records/stops.  A rollback removes the cron line and the tool and keeps the records and the
# state, renamed (they are evidence).
# The workstation first copies stop_evidence.py and this script into /home/ubuntu/rv4_se_incoming/.
# Run as root: bash /home/ubuntu/rv4_se_incoming/install_stop_evidence.sh [--rollback]
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_se_incoming; RL=/usr/local/lib/rv4prod; CD=/etc/cron.d/rv4-stop-evidence
ST=/var/lib/rv4_stopev; LK=/var/lib/rv4_stopev.lock; REC=/home/ubuntu/rv4prod_records/stops
L=/home/ubuntu/rv4prod_records/install_stop_evidence
NEW=df62efc45f9e6e091f8165b466e63ec7ea5e79065c638cad12f982f0a44ca502
SB=e3be343b560f0c7015a48b9daccd660f70d6fa37f95ae40bff7922323bccdb81
CDLINE='* * * * * root /usr/bin/python3 -I /usr/local/lib/rv4prod/stop_evidence.py --cron >> /var/log/rv4_stop_evidence.log 2>&1'
[ "$(id -u)" = 0 ] || { echo "STOP: run as root" >&2; exit 1; }
sha() { sha256sum "$1" | cut -c1-64; }
ts() { date -u +%Y%m%dT%H%M%SZ; }
if [ "${1:-}" = --rollback ]; then
  [ -e $L/done ] && [ ! -e $L/rolled_back.ok ] || { echo "STOP: no installed run in $L to roll back" >&2; exit 1; }
  rm -f $CD && [ ! -e $CD ] || { echo "ROLLBACK INCOMPLETE: $CD" >&2; exit 1; }
  exec 9>>$LK
  flock -w 900 9 || { echo "ROLLBACK INCOMPLETE: a run or an operation still holds $LK; $CD is removed" >&2; exit 1; }
  rm -f $RL/stop_evidence.py && [ ! -e $RL/stop_evidence.py ] || { echo "ROLLBACK INCOMPLETE: the tool" >&2; exit 1; }
  [ ! -e $ST ] || mv $ST $ST.rolled_back_$(ts) || { echo "ROLLBACK INCOMPLETE: the state" >&2; exit 1; }
  date -u +%FT%TZ > $L/rolled_back.ok
  echo "rolled back: no cron line and no tool; the records stay in $REC"
  exit 0
fi
[ ! -e $L ] || { echo "STOP: $L exists" >&2; exit 1; }
[ "$(sha $I/stop_evidence.py)" = "$NEW" ] || { echo "STOP: not the reviewed stop_evidence.py" >&2; exit 1; }
[ "$(sha $RL/session_boot.py)" = "$SB" ] || { echo "STOP: session_boot.py is not the expected version" >&2; exit 1; }
[ ! -e $CD ] && [ ! -e $RL/stop_evidence.py ] && [ ! -e $ST ] || { echo "STOP: already installed, in part" >&2; exit 1; }
mkdir -p -m 700 $L || exit 1
die() {
  echo "STOP: $*" >&2; echo "$*" >> $L/stopped.txt
  rm -f $CD $RL/stop_evidence.py $RL/.stop_evidence.py.new
  [ ! -e $ST ] || mv $ST $ST.failed_$(ts)
  [ ! -e $CD ] && [ ! -e $RL/stop_evidence.py ] && date -u +%FT%TZ > $L/restored.ok \
    || echo "RESTORE INCOMPLETE: see $L" >&2
  exit 1
}
trap 'die "interrupted by a signal"' INT TERM HUP
install -m 644 -o root -g root $I/stop_evidence.py $RL/.stop_evidence.py.new \
  && mv -f $RL/.stop_evidence.py.new $RL/stop_evidence.py && [ "$(sha $RL/stop_evidence.py)" = "$NEW" ] \
  || die "installing stop_evidence.py"
mkdir -m 700 $ST && python3 -I -c "import time; print(time.time())" > $ST/installed_at || die "the state directory"
mkdir -p -m 755 $REC || die "the records directory"
( cd /tmp && python3 -I $RL/stop_evidence.py --cron ) > $L/first_run.txt 2>&1 || die "the first run failed"
ls $ST/lifecycle_*.jsonl > /dev/null 2>&1 || die "no lifecycle record after the first run"
printf '# rv4: recorder lifecycle observation and stop evidence (QMS #180r1 L, G)\n%s\n' "$CDLINE" > $L/cron.new \
  && install -m 644 -o root -g root $L/cron.new $CD && cmp -s $L/cron.new $CD || die "adding $CD"
trap - INT TERM HUP
date -u +%FT%TZ > $L/done
echo "installed: L and G (stop_evidence.py $NEW); records in $REC"
