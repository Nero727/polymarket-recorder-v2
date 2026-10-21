#!/bin/bash
# Harness for chunk_mindex_hourly.sh (QMS #166), on Linux with the real flock, in a sandbox: the runner with its paths
# moved into the sandbox, the hour fixed at 12 UTC, and stubs for sudo (drops sudo, systemd-run, nice and ionice, and
# records each unit name) and systemctl (Result from $SB/result).  chunk_mindex.py runs for real on a small raw tree.
#   R1  a run indexes every chunk: written records, status done, its own .heavy.want flag removed;
#   R2  the heavy lock is held elsewhere: deferred, each pending record counts it, the flag removed;
#   R3  a foreign .heavy.want flag (a restore's) is neither overwritten nor removed;
#   R4  MAX=1 of three chunks: the oldest first, the rest pending; the next run takes the next;
#   R5  the previous run is still active: skipped, nothing changed;
#   R6  a failed scope (Result oom-kill) is passed to settle and reset;
#   R7  every step ran in a named scope (ledger, select, batch, settle).
# Run on the box from recorder_v4/production:  bash test_chunk_mindex_hourly.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
setup() {
  SB=$(mktemp -d); export SB
  Q=$SB/q; RAW=$SB/raw; mkdir -p $Q $SB/bin $RAW/dev/session_100_aa $RAW/second/session_200_bb
  cp $HERE/chunk_mindex.py $Q/
  sed -e "s#^Q=/home/ubuntu/rv4_quality; OUT=\$Q/mindex; RAW=/srv/rv4prod/raw#Q=$Q; OUT=\$Q/mindex; RAW=$RAW#" \
      -e 's#$(date -u +%H)#12#g' -e "1a echo \$\$ >> $SB/runpid" $HERE/chunk_mindex_hourly.sh > $SB/run.sh
  grep -q "^Q=$Q;" $SB/run.sh || { echo "sandbox rewrite failed"; exit 1; }
  cat > $SB/bin/sudo <<'EOF'
#!/bin/bash
while [ $# -gt 0 ]; do case $1 in
  -n) shift;; -u) shift 2;; sudo) shift;; nice) shift 3;; ionice) shift 2;;
  systemctl) shift; exec $SB/bin/systemctl "$@";;
  systemd-run) shift; while [ $# -gt 0 ]; do case $1 in --quiet|--scope) shift;; --unit) echo "$2" >> $SB/units; shift 2;;
                 -p) shift 2;; *) break;; esac; done;;
  *) break;; esac; done
[ -e $SB/hang_batch ] && [ "${4:-}" = batch ] &&{ touch $SB/in_batch; while [ -e $SB/hang_batch ]; do sleep 0.1; done; }
exec "$@"
EOF
  cat > $SB/bin/systemctl <<'EOF'
#!/bin/bash
case $1 in show) cat $SB/result 2>/dev/null || echo success;; reset-failed) echo "$2" >> $SB/resets;; esac
EOF
  chmod +x $SB/bin/*
  python3 - "$RAW" <<'EOF'
import gzip, hashlib, json, sys
from pathlib import Path
raw = Path(sys.argv[1])
for ns, st, sid, hours in (("dev", "pm", "100_aa", ("2026102110", "2026102111")), ("second", "pmb", "200_bb", ("2026102112",))):
    for h in hours:
        lines = b"".join((json.dumps({"o": i, "m": 1000 * i + int(h[-2:])}) + "\n").encode() for i in range(1, 4))
        data = gzip.compress(lines)
        name = f"{st}_{sid}_{h}_001"
        (raw / ns / f"session_{sid}" / f"{name}.jsonl.gz").write_bytes(data)
        (raw / ns / f"session_{sid}" / f"{name}.manifest.json").write_text(json.dumps({
            "session": sid, "stream": st, "hour": h, "part": 1, "status": "complete", "gz": f"{name}.jsonl.gz",
            "gz_bytes": len(data), "gz_sha256": hashlib.sha256(data).hexdigest(),
            "raw_sha256": hashlib.sha256(lines).hexdigest(), "raw_lines": 3}))
EOF
}
run() { env PATH=$SB/bin:$PATH "$@" bash $SB/run.sh >> $SB/log 2>&1; }
states() { python3 -c "
import json, sys
from pathlib import Path
print(' '.join(sorted(json.loads(p.read_text())['state'] for p in Path(sys.argv[1]).glob('*/session_*/*.json'))))" $Q/mindex/.ledger; }
lastrun() { python3 -c "import json,sys; print(json.load(open(sys.argv[1]))['outcome'])" $Q/mindex/.status/last_run.json; }

echo "R1: a run indexes every chunk"
setup; run
check "three written, status done, no flag left" '[ "$(states)" = "written written written" ] && [ "$(lastrun)" = done ] && [ ! -e $Q/.heavy.want ]'
check "R7: ledger, select, batch and settle each in a named scope" \
  '[ "$(sed -E "s/^rv4-mindex-([a-z]+)-[0-9]+$/\1/" $SB/units | tr "\n" " ")" = "ledger select batch settle " ]'
rm -rf $SB

echo "R2: the heavy lock is held elsewhere -> deferred"
setup; ( exec 9> $Q/.heavy.lock; flock 9; touch $SB/held; sleep 8 ) & while [ ! -e $SB/held ]; do sleep 0.1; done
run WAIT=3 & r=$!; k=0; while [ ! -s $Q/.heavy.want ] && [ $k -lt 50 ]; do sleep 0.1; k=$((k+1)); done
w=$(cat $Q/.heavy.want 2>/dev/null); wait $r; wait
check "while it waits the flag holds the runner's PID" '[ -n "$w" ] && [ "$w" = "$(tail -1 $SB/runpid)" ]'
check "three pending with one deferral each, status deferred, no flag left" '[ "$(states)" = "pending pending pending" ] && [ "$(lastrun)" = deferred ] && [ ! -e $Q/.heavy.want ] && [ "$(grep -h "\"deferrals\": 1" $Q/mindex/.ledger/*/session_*/*.json | wc -l)" = 3 ]'
rm -rf $SB

echo "R3: a foreign .heavy.want flag is kept"
setup; echo 999999 > $Q/.heavy.want; run
check "the run completes and the flag is unchanged" '[ "$(states)" = "written written written" ] && [ "$(cat $Q/.heavy.want)" = 999999 ]'
rm -rf $SB

echo "R4: MAX=1 -> the oldest first, the next run the next"
setup; run MAX=1
check "the oldest hour written, two pending" '[ "$(states)" = "pending pending written" ] && python3 -c "import json; assert json.load(open(\"$Q/mindex/.ledger/dev/session_100_aa/pm_2026102110_001.json\"))[\"state\"] == \"written\""'
run MAX=1
check "the second run takes the next hour" 'python3 -c "import json; assert json.load(open(\"$Q/mindex/.ledger/dev/session_100_aa/pm_2026102111_001.json\"))[\"state\"] == \"written\""'
rm -rf $SB

echo "R5: the previous run is still active -> skipped"
setup; touch $SB/hang_batch; run & k=0; while [ ! -e $SB/in_batch ] && [ $k -lt 300 ]; do sleep 0.1; k=$((k+1)); done
run; grep -q "previous run still active; skipped" $SB/log; s=$?; rm -f $SB/hang_batch; wait
check "the second run skipped; the first completes" '[ $s = 0 ] && [ "$(states)" = "written written written" ]'
rm -rf $SB

echo "R6: a failed scope's Result is passed to settle and reset"
setup; echo oom-kill > $SB/result; run
check "settled with oom-kill, the scope reset" 'grep -q "\"scope_result\": \"oom-kill\"" $Q/mindex/.ledger/attempts/*.settled && grep -q "^rv4-mindex-batch-" $SB/resets'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
