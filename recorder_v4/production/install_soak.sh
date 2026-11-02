#!/bin/bash
# The soak machinery (DESIGN_SOAK.md E1-E3; QMS #182): installs into /usr/local/lib/rv4prod soak_sampler.py,
# soak_identity.py, soak_declare.py, soak_check.py and restart_staggered.sh (stop_evidence.py and session_boot.py are
# there already), and three root cron files:
#   rv4-soak-sampler   every minute: the minute sample, the m-index status snapshots, the daily snapshot;
#   rv4-soak-identity  hourly at :05: the configuration identity snapshot;
#   rv4-soak-check     daily at 04:40: soak_check.py --latest (nothing until a declaration exists).
# Nothing here acts on a recorder.
# --prep (once, before the declaration; recorded in /home/ubuntu/rv4prod_records/soak/prep_<UTC>):
#   - the failed units are listed, then only the failed rv4-seg-*, rv4-g10-* and run-r*.scope units are reset
#     (pipeline timeouts and failures of 10-23..11-01; the journal keeps their history; nothing else is touched);
#   - service_check's baseline is renewed (the operator retired trades_sidecar on 11-01), with the old one kept beside
#     it, and one service_check run is recorded.
# --rollback: the cron files and the tools removed; records, samples and snapshots kept.
# The workstation first copies the five tools and this script into /home/ubuntu/rv4_soak_incoming/.
# Run as root: bash /home/ubuntu/rv4_soak_incoming/install_soak.sh [--prep | --rollback]
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_soak_incoming; RL=/usr/local/lib/rv4prod; REC=/home/ubuntu/rv4prod_records/soak
L=/home/ubuntu/rv4prod_records/install_soak; CD=/etc/cron.d; H=/home/ubuntu/rv4_quality
TOOLS="soak_sampler.py soak_identity.py soak_declare.py soak_check.py restart_staggered.sh"
CRONS="rv4-soak-sampler rv4-soak-identity rv4-soak-check"
pin() { case $1 in
  soak_sampler.py) echo b9d22ff2b4a0a2fc76dfa04bd04e04dd271225f12f54dc80415d6721717e4baa;;
  soak_identity.py) echo 0b2344ddf7a1e9f178a6f9f471eada0abc242afcfc648d7de4f06071c4daaada;;
  soak_declare.py) echo bfaa734e626ec80e403296494882f73b63d1dde829d49b2b7566b972e6f00bc8;;
  soak_check.py) echo 774a2fe556856a961499882d8eb01f9e9a2412dbed64823400f4342578ec91df;;
  restart_staggered.sh) echo f87beb6a75f592e0950ed954e394efe1b45d378de06b948ed3c73860722db6b0;;
  esac; }
cronline() { case $1 in
  rv4-soak-sampler) echo "* * * * * root /usr/bin/python3 -I $RL/soak_sampler.py --cron >> /var/log/rv4_soak_sampler.log 2>&1";;
  rv4-soak-identity) echo "5 * * * * root /usr/bin/python3 -I $RL/soak_identity.py --snapshot $REC/identity >> /var/log/rv4_soak_identity.log 2>&1";;
  rv4-soak-check) echo "40 4 * * * root /usr/bin/python3 -I $RL/soak_check.py --latest >> /var/log/rv4_soak_check.log 2>&1";;
  esac; }
[ "$(id -u)" = 0 ] || { echo "STOP: run as root" >&2; exit 1; }
sha() { sha256sum "$1" | cut -c1-64; }
ts() { date -u +%Y%m%dT%H%M%SZ; }

if [ "${1:-}" = --rollback ]; then
  [ -e $L/done ] && [ ! -e $L/rolled_back.ok ] || { echo "STOP: no installed run in $L to roll back" >&2; exit 1; }
  for c in $CRONS; do rm -f $CD/$c; done
  for t in $TOOLS; do rm -f $RL/$t; done
  for c in $CRONS; do [ ! -e $CD/$c ] || { echo "ROLLBACK INCOMPLETE: $CD/$c" >&2; exit 1; }; done
  date -u +%FT%TZ > $L/rolled_back.ok
  echo "rolled back: no soak cron files and no soak tools; records kept in $REC"
  exit 0
fi

if [ "${1:-}" = --prep ]; then
  [ -e $L/done ] && [ ! -e $L/rolled_back.ok ] || { echo "STOP: install first" >&2; exit 1; }
  P=$REC/prep_$(ts); mkdir -p -m 755 $P || exit 1
  systemctl list-units --failed --no-legend --plain > $P/failed_before.txt || exit 1
  awk '{print $1}' $P/failed_before.txt | grep -E '^(rv4-(seg|g10)-.*\.scope|run-r[0-9a-f]+\.scope)$' > $P/reset.txt
  while read -r u; do systemctl reset-failed "$u" || echo "reset-failed $u failed" >> $P/errors.txt; done < $P/reset.txt
  systemctl list-units --failed --no-legend --plain > $P/failed_after.txt
  if [ -e $H/health/service_baseline.json ]; then
    mv $H/health/service_baseline.json $H/health/service_baseline.before_soak_$(ts).json || exit 1
  fi
  sudo -n -u ubuntu /usr/bin/python3 -I $H/service_check.py --baseline > $P/baseline.txt 2>&1 \
    || { echo "STOP: the new service_check baseline failed (see $P)" >&2; exit 1; }
  sudo -n -u ubuntu /usr/bin/python3 -I $H/service_check.py > $P/service_check.txt 2>&1; echo "exit $?" >> $P/service_check.txt
  date -u +%FT%TZ > $P/done
  echo "prep done: $(wc -l < $P/reset.txt) failed pipeline scopes reset, $(wc -l < $P/failed_after.txt) failed units left; baseline renewed; see $P"
  exit 0
fi

[ ! -e $L ] || { echo "STOP: $L exists" >&2; exit 1; }
for t in $TOOLS; do [ "$(sha $I/$t)" = "$(pin $t)" ] || { echo "STOP: $t is not the reviewed file" >&2; exit 1; }; done
for t in $TOOLS; do [ ! -e $RL/$t ] || { echo "STOP: $RL/$t exists" >&2; exit 1; }; done
for c in $CRONS; do [ ! -e $CD/$c ] || { echo "STOP: $CD/$c exists" >&2; exit 1; }; done
[ -e $RL/stop_evidence.py ] && [ -e $RL/session_boot.py ] || { echo "STOP: L is not installed" >&2; exit 1; }
mkdir -p -m 700 $L || exit 1
die() {
  echo "STOP: $*" >&2; echo "$*" >> $L/stopped.txt
  for c in $CRONS; do rm -f $CD/$c; done
  for t in $TOOLS; do rm -f $RL/$t $RL/.$t.new; done
  date -u +%FT%TZ > $L/restored.ok
  exit 1
}
trap 'die "interrupted by a signal"' INT TERM HUP
for t in $TOOLS; do
  m=644; [ "${t##*.}" = sh ] && m=755
  install -m $m -o root -g root $I/$t $RL/.$t.new && mv -f $RL/.$t.new $RL/$t && [ "$(sha $RL/$t)" = "$(pin $t)" ] \
    || die "installing $t"
done
( cd /tmp && /usr/bin/python3 -I -c "import sys; sys.path.insert(0, sys.argv[1])
import soak_sampler, soak_identity, soak_declare, soak_check" $RL ) || die "the tools do not import"
mkdir -p -m 755 $REC $REC/identity || die "the records directory"
( cd /tmp && /usr/bin/python3 -I $RL/soak_sampler.py --cron ) > $L/first_sample.txt 2>&1 || die "the first sample failed"
( cd /tmp && /usr/bin/python3 -I $RL/soak_identity.py --snapshot $REC/identity ) > $L/first_identity.txt 2>&1 \
  || die "the first identity snapshot failed"
for c in $CRONS; do
  printf '# rv4: soak machinery (QMS #182)\n%s\n' "$(cronline $c)" > $L/$c.new \
    && install -m 644 -o root -g root $L/$c.new $CD/$c && cmp -s $L/$c.new $CD/$c || die "adding $CD/$c"
done
trap - INT TERM HUP
date -u +%FT%TZ > $L/done
echo "installed: the soak tools and cron files; records in $REC"
