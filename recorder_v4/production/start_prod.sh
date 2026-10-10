#!/bin/bash
# recorder_v4 supervised start (QMS #107r1 E1).  The workstation runs this 180 s before a quarter-hour boundary.
# Refuses unless: the install completed with verify exit 0; the installed unit/watch files and the package still match
# their pins; recorder_v2 inactive and trades_sidecar active; >= 5 GB free now; the watch timer is active and its
# newest health record is under 3 minutes old and parseable.  Records the results, starts, and records the state 20 s
# later.  Run as: ssh PolyBot 'bash -s' < start_prod.sh
set -u -o pipefail
umask 077
R=/home/ubuntu/rv4; L=/home/ubuntu/rv4prod_records
die() { echo "STOP: $*" >&2; echo "$*" > $L/start_refused.txt; exit 1; }
[ -f $L/install_ok.txt ] && [ "$(cat $L/verify.exit)" = "0" ] || die "install not complete or verify failed"
[ ! -e $L/start_epoch ] || die "already started once (see $L/start_epoch)"
want() { grep " [*]\?$1\$" $L/installed_SHA256SUMS | cut -c1-64; }
[ "$(sha256sum /etc/systemd/system/recorder_v4.service | cut -c1-64)" = "$(want recorder_v4.service)" ] || die "unit pin"
[ "$(sha256sum /etc/systemd/system/rv4prod-watch.service | cut -c1-64)" = "$(want rv4prod-watch.service)" ] || die "watch unit pin"
[ "$(sha256sum /usr/local/lib/rv4prod/rv4prod_watch.py | cut -c1-64)" = "$(want rv4prod_watch.py)" ] || die "watch script pin"
(cd $R && sha256sum -c --quiet SHA256SUMS) || die "package pins"
[ "$(systemctl is-active recorder_v2.service)" = "inactive" ] || die "recorder_v2 is not inactive"
[ "$(systemctl is-active trades_sidecar.service)" = "active" ] || die "trades_sidecar is not active"
[ "$(systemctl is-active recorder_v4.service)" != "active" ] || die "recorder_v4 is already active"
free=$(df -B1 --output=avail / | tail -1 | tr -d ' ')
[ "$free" -ge 5000000000 ] || die "less than 5 GB free ($free B)"
[ "$(systemctl is-active rv4prod-watch.timer)" = "active" ] || die "watch timer not active"
h=$(sudo bash -c 'ls -1 /var/lib/rv4prod_health/health_*.jsonl 2>/dev/null | tail -1')
[ -n "$h" ] || die "no health record yet"
sudo tail -n 1 "$h" | python3 -I -c "import json, sys, time; r = json.loads(sys.stdin.read()); \
sys.exit(0 if time.time() - r['t'] < 180 and isinstance(r['free_b'], int) else 1)" || die "no fresh, parseable health record"
printf 'free_b=%s\nhealth_file=%s\nchecked_utc=%s\n' "$free" "$h" "$(date -u +%FT%TZ)" > $L/prestart_checks.txt
sudo systemctl start recorder_v4.service || die "start failed"
date -u +%s > $L/start_epoch
sleep 20
systemctl show recorder_v4.service -p ActiveState -p SubState -p NRestarts -p InvocationID -p ConditionResult \
  > $L/state_after_20s.txt
cat $L/state_after_20s.txt
[ "$(systemctl show -p ActiveState --value recorder_v4.service)" = "active" ] || { echo "STOP: not active after 20 s" >&2; exit 1; }
echo "started; prestart checks in $L/prestart_checks.txt"
