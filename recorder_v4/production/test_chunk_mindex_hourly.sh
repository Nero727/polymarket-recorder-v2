#!/bin/bash
# Harness for chunk_mindex_hourly.sh (QMS #166), on Linux, in a sandbox: the runner with its paths moved into the
# sandbox and the hour fixed at 12 UTC; a sudo stub drops sudo and systemd-run (it records each scope's unit,
# launch time, RuntimeMaxSec and TimeoutStopSec), and the real nice, ionice and chunk_mindex.py run (the batch takes
# the real heavy lock); a systemctl stub gives the Result from $SB/result and reports every scope inactive; a date
# stub gives `date +%s` from $SB/clock when that file exists
# (the stub sudo can advance it to make a step slow).  Descriptor lifetime under the real sudo and systemd is
# test_chunk_mindex_scope.sh.
#   R1  a run indexes every chunk: written records, status done; no .heavy.want flag is ever written;
#   R2  the heavy lock is held elsewhere: the batch exits 75 before selecting, deferred, each pending record counts it;
#   R3  MAX=1 of three chunks: the oldest first, the rest pending; the next run takes the next;
#   R4  the previous run is still active: skipped, nothing changed;
#   R5  a failed scope (Result oom-kill) is passed to settle and reset;
#   R6  ledger, batch and settle each ran in a named scope, every one with TimeoutStopSec 10;
#   R7  a slow ledger at 23:47 (4 min): the batch and the settle are launched with their enforced ends before 23:58,
#       the batch's 60 s before;
#   R8  a slower ledger (8 min): too little time, so no batch is launched and no attempt recorded; deferred;
#   R9  the batch scope has CPUQuota 100%, the bookkeeping scopes 50% (QMS #168).
# Run on the box from recorder_v4/production:  bash test_chunk_mindex_hourly.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
setup() {
  SB=$(mktemp -d); export SB
  Q=$SB/q; RAW=$SB/raw; mkdir -p $Q $SB/bin $RAW/dev/session_100_aa $RAW/second/session_200_bb
  cp $HERE/chunk_mindex.py $HERE/pmb_ref.py $Q/
  sed -e "s#^Q=/home/ubuntu/rv4_quality; OUT=\$Q/mindex; RAW=/srv/rv4prod/raw#Q=$Q; OUT=\$Q/mindex; RAW=$RAW#" \
      -e "s#^SEALS=/var/lib/rv4_seal; DRIVE=.*#SEALS=$SB/seals; DRIVE=$SB/drive#" -e 's#$(date -u +%H)#12#g' $HERE/chunk_mindex_hourly.sh > $SB/run.sh
  grep -q "^Q=$Q;" $SB/run.sh || { echo "sandbox rewrite failed"; exit 1; }
  cat > $SB/bin/sudo <<'EOF'
#!/bin/bash
unit= rms= tss= cpu=
while [ $# -gt 0 ]; do case $1 in
  -n) shift;; -u) shift 2;; sudo) shift;;
  systemctl) shift; exec $SB/bin/systemctl "$@";;
  systemd-run) shift; while [ $# -gt 0 ]; do case $1 in --quiet|--scope) shift;; --unit) unit=$2; shift 2;;
                 -p) case $2 in RuntimeMaxSec=*) rms=${2#*=};; TimeoutStopSec=*) tss=${2#*=};;
                       CPUQuota=*) cpu=${2#*=};; esac; shift 2;;
                 *) break;; esac; done
               echo "$unit $(date +%s) $rms $tss $cpu" >> $SB/scopes;;
  *) break;; esac; done
case "$unit" in rv4-mindex-ledger-*) [ -e $SB/slow_ledger ] && echo $(( $(cat $SB/clock) + $(cat $SB/slow_ledger) )) > $SB/clock;; esac
for a in "$@"; do [ "$a" = run ] && [ -e $SB/hang_batch ] && { touch $SB/in_batch; while [ -e $SB/hang_batch ]; do sleep 0.1; done; }; done
exec "$@"
EOF
  cat > $SB/bin/systemctl <<'EOF'
#!/bin/bash
case "$*" in *ActiveState*) echo inactive;; show*) cat $SB/result 2>/dev/null || echo success;;
  reset-failed*) echo "$2" >> $SB/resets;; esac
EOF
  cat > $SB/bin/date <<'EOF'
#!/bin/bash
if [ -e $SB/clock ]; then case "$*" in +%s) cat $SB/clock; exit;; +%s%N) echo "$(cat $SB/clock)$(/bin/date +%N)"; exit;; esac; fi
exec /bin/date "$@"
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
lastrun() { python3 -c "import json,sys; d=json.load(open(sys.argv[1])); print(d['outcome'], d['detail'])" $Q/mindex/.status/last_run.json; }
scope() { grep "^rv4-mindex-$1-" $SB/scopes | tail -1; }            # unit launch RuntimeMaxSec TimeoutStopSec CPUQuota
at2347() { echo $(( ($(/bin/date +%s) / 86400) * 86400 + 23 * 3600 + 47 * 60 )) > $SB/clock; }

echo "R1: a run indexes every chunk"
setup; run
check "three written, status done, no want flag" '[ "$(states)" = "written written written" ] && [ "$(lastrun | cut -d" " -f1)" = done ] && [ ! -e $Q/.heavy.want ]'
check "R6: ledger, batch and settle each in a named scope with TimeoutStopSec 10" \
  '[ "$(cut -d" " -f1 $SB/scopes | sed -E "s/^rv4-mindex-([a-z]+)-[0-9]+$/\1/" | tr "\n" " ")" = "ledger batch settle " ] && [ "$(cut -d" " -f4 $SB/scopes | sort -u)" = 10 ]'
check "R9: the batch has CPUQuota 100%, ledger and settle 50%" \
  '[ "$(scope batch | cut -d" " -f5)" = 100% ] && [ "$(scope ledger | cut -d" " -f5)" = 50% ] && [ "$(scope settle | cut -d" " -f5)" = 50% ]'
rm -rf $SB

echo "R2: the heavy lock is held elsewhere -> the batch exits 75, deferred"
setup; ( exec 9> $Q/.heavy.lock; flock 9; touch $SB/held; sleep 30 ) & h=$!; while [ ! -e $SB/held ]; do sleep 0.1; done
t0=$(/bin/date +%s); run; t1=$(/bin/date +%s); kill $h 2>/dev/null; wait
check "within 10 s; three pending with one deferral each, status deferred, no attempt" '[ $((t1 - t0)) -lt 10 ] && [ "$(states)" = "pending pending pending" ] && [ "$(lastrun)" = "deferred heavy lock busy" ] && [ "$(grep -h "\"deferrals\": 1" $Q/mindex/.ledger/*/session_*/*.json | wc -l)" = 3 ] && [ -z "$(ls $Q/mindex/.ledger/attempts 2>/dev/null)" ]'
rm -rf $SB

echo "R3: MAX=1 -> the oldest first, the next run the next"
setup; run MAX=1
check "the oldest hour written, two pending" '[ "$(states)" = "pending pending written" ] && python3 -c "import json; assert json.load(open(\"$Q/mindex/.ledger/dev/session_100_aa/pm_2026102110_001.json\"))[\"state\"] == \"written\""'
run MAX=1
check "the second run takes the next hour" 'python3 -c "import json; assert json.load(open(\"$Q/mindex/.ledger/dev/session_100_aa/pm_2026102111_001.json\"))[\"state\"] == \"written\""'
rm -rf $SB

echo "R4: the previous run is still active -> skipped"
setup; touch $SB/hang_batch; run & k=0; while [ ! -e $SB/in_batch ] && [ $k -lt 300 ]; do sleep 0.1; k=$((k+1)); done
run; grep -q "previous run still active; skipped" $SB/log; s=$?; rm -f $SB/hang_batch; wait
check "the second run skipped; the first completes" '[ $s = 0 ] && [ "$(states)" = "written written written" ]'
rm -rf $SB

echo "R5: a failed scope's Result is passed to settle and reset"
setup; echo oom-kill > $SB/result; run
check "settled with oom-kill, the scope reset" 'grep -q "\"scope_result\": \"oom-kill\"" $Q/mindex/.ledger/attempts/*.settled && grep -q "^rv4-mindex-batch-" $SB/resets'
rm -rf $SB

echo "R7: a 4-minute ledger at 23:47 -> enforced ends before 23:58"
setup; at2347; echo 240 > $SB/slow_ledger; cutoff=$(( ($(cat $SB/clock) / 86400 + 1) * 86400 - 120 )); run
read -r _ bl br bt _ <<< "$(scope batch)"; read -r _ sl sr st _ <<< "$(scope settle)"
check "batch launched 23:51 with its end + 60 s before 23:58; settle's end before 23:58; all written" \
  '[ "$bl" = $((cutoff - 420)) ] && [ $((bl + br + bt + 60)) -le $cutoff ] && [ $((sl + sr + st)) -le $cutoff ] && [ "$(states)" = "written written written" ]'
rm -rf $SB

echo "R8: an 8-minute ledger at 23:47 -> no batch, deferred"
setup; at2347; echo 480 > $SB/slow_ledger; run
check "no batch scope, no attempt, three pending with a deferral, status deferred" \
  '[ -z "$(scope batch)" ] && [ -z "$(ls $Q/mindex/.ledger/attempts 2>/dev/null)" ] && [ "$(states)" = "pending pending pending" ] && [ "$(lastrun)" = "deferred maintenance window" ] && [ "$(grep -h "\"maintenance window\"" $Q/mindex/.ledger/*/session_*/*.json | wc -l)" = 3 ]'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
