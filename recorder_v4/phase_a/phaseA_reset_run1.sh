#!/bin/bash
# Phase-A run-1 reset (proposed at QMS #104r4). Run 1 stopped at A5 (one test-timing race in the test suite).
# Every run-1 artifact is KEPT by renaming; only the derived credential copy (re-provisioned by A3 from the bot's
# .env) and the private rv4capture account are removed, so the UNCHANGED A0-A3 guards provision afresh.
# Touches no production service, unit, folder or log. Run as: ssh PolyBot 'bash -s' < phaseA_reset_run1.sh
set -u -o pipefail
umask 077
die() { echo "STOP: $*" >&2; exit 1; }
cd /home/ubuntu || die "no home directory"
[ "$(cat rv4_steps/A5.exit 2>/dev/null)" = "1" ] || die "the box is not in the stopped-at-A5 run-1 state"
for s in A6start A6finish A6kill A6canary A6dstart A6dfinish A6e A7 A8 A9; do
  [ ! -e "rv4_steps/$s.claim" ] || die "step $s was started: not the stopped-at-A5 state"
done
units=$(systemctl list-units 'rv4-*' --type=service --state=activating,active,reloading,deactivating --no-legend --plain) \
  || die "cannot list the private units"
[ -z "$(printf '%s\n' "$units" | awk 'NF {print $1}')" ] || die "private units are still active"
[ "$(systemctl is-active recorder_v2.service)" = "inactive" ] || die "recorder_v2 baseline differs: ask the operator"
[ "$(systemctl is-active trades_sidecar.service)" = "active" ] || die "sidecar baseline differs: ask the operator"
K=/home/ubuntu/rv4_run1_A5fail
[ ! -e "$K" ] && [ ! -e /srv/rv4_run1_A5fail ] || die "a run-1 archive location already exists"
mkdir -m 700 "$K" || die "run-1 folder"
find rv4_evidence rv4_steps -type f -print0 | sort -z | xargs -0 sha256sum > "$K/run1_inventory.sha256" \
  || die "run-1 inventory"
mv rv4 rv4_evidence rv4_steps AWS_HANDOVER_PHASE_A.md rv4_handover_rev6d.tar.gz "$K"/ || die "keeping run-1 files"
sudo chown -R root:root /srv/rv4 && sudo mv /srv/rv4 /srv/rv4_run1_A5fail \
  || die "keeping /srv/rv4"                             # root-owned, so a new rv4capture cannot inherit run-1 files
sudo rm -f -- /etc/recorder_v4.env || die "removing the derived credential copy"
sudo userdel rv4capture || die "removing the private account"
if id rv4capture > /dev/null 2>&1; then die "rv4capture still exists"; fi
if sudo test -e /etc/recorder_v4.env; then die "the credential copy still exists"; fi
for x in rv4 rv4_evidence rv4_steps AWS_HANDOVER_PHASE_A.md /srv/rv4; do [ ! -e "$x" ] || die "$x still present"; done
[ "$(systemctl is-active recorder_v2.service)" = "inactive" ] && [ "$(systemctl is-active trades_sidecar.service)" = "active" ] \
  || die "production baseline changed"
echo "reset done: run 1 kept in $K (inventory run1_inventory.sha256) and /srv/rv4_run1_A5fail"
