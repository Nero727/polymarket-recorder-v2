#!/bin/bash
# Offline harness for bin_windows_hourly.sh (QMS #153 R2): dispositions and fair progress.  Stubs: sudo (drops its
# options and systemd-run's scope options), nice (runs a fake bin_windows: per hour a scripted exit code; exit 0
# writes the evidence file), rclone (records the upload).  Run from recorder_v4/production:  bash test_bin_windows_hourly.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
setup() {                               # $@: hours "SID_H:code[,code...]" (codes consumed one per call)
  SB=$(mktemp -d); export SB
  Q=$SB/home/rv4_quality; mkdir -p $SB/bin $SB/exits
  for spec in "$@"; do
    sh_=${spec%%:*}; codes=${spec#*:}; sid=${sh_%_*}
    mkdir -p $Q/segments/session_$sid; echo "{}" > $Q/segments/session_$sid/segments_$sh_.json
    echo "$codes" | tr ',' '\n' > $SB/exits/$sh_
  done
  cat > $SB/bin/sudo <<'EOF'
#!/bin/bash
[ "$1" = -n ] && shift
if [ "$1" = systemd-run ]; then shift; while [ $# -gt 0 ]; do case $1 in --*) shift;; -p) shift 2;; *) break;; esac; done; fi
[ "$1" = -u ] && shift 2
exec "$@"
EOF
  cat > $SB/bin/nice <<'EOF'
#!/bin/bash
while [ $# -gt 0 ] && [[ "$1" != *bin_windows.py ]]; do shift; done
shift; raw=$1; r=$2; out=$3
b=$(basename $r .json); sh_=${b#segments_}
echo $sh_ >> $SB/calls
code=$(head -1 $SB/exits/$sh_); [ "$(wc -l < $SB/exits/$sh_)" -gt 1 ] && sed -i 1d $SB/exits/$sh_
[ "$code" = 0 ] && echo '{"windows": []}' > $out/bin_windows_$sh_.json
exit $code
EOF
  printf '#!/bin/bash\n[ "$1" = -n ] && shift 2\nexec "$@"\n' > $SB/bin/ionice   # not reached (nice handles all)
  printf '#!/bin/bash\necho "$@" >> $SB/rclone.log\nexit 0\n' > $SB/bin/rclone
  printf '#!/bin/bash\nexit 0\n' > $SB/bin/flock
  chmod +x $SB/bin/*
  sed -e "s#/home/ubuntu#$SB/home#g" $HERE/bin_windows_hourly.sh > $SB/run.sh
}
go() { PATH=$SB/bin:$PATH MAX=${1:-40} bash $SB/run.sh > $SB/out.txt 2>&1; }
O() { echo $SB/home/rv4_quality/bin_windows; }
calls() { cat $SB/calls 2>/dev/null | tr '\n' ' '; }
S1=1792238196_b6ad44f2; S2=1792356012_87efad33

echo "A: evidence for every hour, oldest hour first across sessions, uploaded"
setup ${S2}_2026101821:0 ${S1}_2026101811:0 ${S1}_2026101812:0; go
check "three evidence files, oldest first" '[ "$(ls $(O)/bin_windows_*.json | wc -l)" = 3 ] && [ "$(calls)" = "${S1}_2026101811 ${S1}_2026101812 ${S2}_2026101821 " ] && grep -q "bin_windows" $SB/rclone.log'
go
check "a second run calls nothing" '[ "$(calls)" = "${S1}_2026101811 ${S1}_2026101812 ${S2}_2026101821 " ]'
rm -rf $SB

echo "B: no input -> an explicit unknown disposition, not retried"
setup ${S1}_2026101811:4 ${S1}_2026101812:0; go; go
check "the absent record, status unknown, one call" 'grep -q "\"status\": \"unknown\"" $(O)/bin_windows_${S1}_2026101811.absent.json && [ "$(grep -c 2026101811 $SB/calls)" = 1 ] && [ -e $(O)/bin_windows_${S1}_2026101812.json ]'
rm -rf $SB

echo "C: repeated failures -> retried, then a failed disposition after 3 attempts"
setup ${S1}_2026101811:1,5,1,0; go; go
check "two attempts, no disposition yet" '[ "$(cat $(O)/.state/${S1}_2026101811.attempts)" = 2 ] && [ ! -e $(O)/bin_windows_${S1}_2026101811.failed.json ]'
go; go
check "the third attempt writes the failed disposition; never retried" '[ -e $(O)/bin_windows_${S1}_2026101811.failed.json ] && [ "$(grep -c 2026101811 $SB/calls)" = 3 ] && grep -q "3 failed attempts, the last with exit 1" $(O)/bin_windows_${S1}_2026101811.failed.json'
rm -rf $SB

echo "D: absent and not-ready hours never block newer hours (MAX counts real work only)"
setup ${S1}_2026101801:4 ${S1}_2026101802:4 ${S1}_2026101803:3 ${S1}_2026101804:0 ${S1}_2026101805:0 ${S1}_2026101806:0; go 2
check "with MAX 2: two evidence files after the absent and not-ready hours" '[ -e $(O)/bin_windows_${S1}_2026101804.json ] && [ -e $(O)/bin_windows_${S1}_2026101805.json ] && [ ! -e $(O)/bin_windows_${S1}_2026101806.json ] && [ -e $(O)/bin_windows_${S1}_2026101801.absent.json ]'
go 2
check "the next run: the not-ready hour retried, the newer hour done" '[ -e $(O)/bin_windows_${S1}_2026101806.json ] && [ "$(grep -c 2026101803 $SB/calls)" = 2 ] && [ "$(grep -c 2026101801 $SB/calls)" = 1 ]'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
