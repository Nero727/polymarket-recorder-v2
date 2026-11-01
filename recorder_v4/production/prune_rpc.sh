#!/bin/bash
# Nightly local pruning of the chain check's RPC evidence (QMS #178 D2, R3, R4; prune_rpc.py): an evidence file is
# deleted from the box only once chain_recovered.py has consumed it validly and the evidence, its report and the
# chain_recovered output are md5-equal on Drive.  prune_rpc.py takes the chain runner's lock itself (non-blocking).
# Capped scope; the ledger is copied to Drive "Recorder v4 quality/prune_rpc" after each run.
# cron (ubuntu): 20 3 * * * /home/ubuntu/rv4_quality/prune_rpc.sh >> /home/ubuntu/rv4_quality/prune_rpc.log 2>&1
set -u -o pipefail
Q=/home/ubuntu/rv4_quality
mkdir -p $Q/prune_rpc
sudo -n systemd-run --quiet --scope -p MemoryMax=200M -p MemorySwapMax=0 -p CPUQuota=30% -p RuntimeMaxSec=1800 \
  sudo -n -u ubuntu nice -n 19 /usr/bin/python3 -I $Q/prune_rpc.py $Q/pm_chain $Q/chain_recovered \
  $Q/prune_rpc/ledger.jsonl $Q/.pm_chain.lock
rc=$?
echo "$(date -u +%FT%TZ) prune_rpc exit $rc"
if [ -s $Q/prune_rpc/ledger.jsonl ]; then
  timeout 300 rclone copy $Q/prune_rpc "drive:Recorder v4 quality/prune_rpc" -q \
    || echo "$(date -u +%FT%TZ) prune_rpc ledger upload failed (kept locally; the next run retries)"
fi
exit $rc
