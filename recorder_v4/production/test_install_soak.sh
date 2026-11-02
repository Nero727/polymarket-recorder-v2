#!/bin/bash
# Offline harness for install_soak.sh (QMS #182) in a sandbox: every path (also inside the copied tools) set by sed,
# so nothing real is written; systemctl, sudo and service_check.py stubbed for --prep.
# Cases: A success; B a tool not the reviewed file; C a cron file already present; D the tools do not import; E --prep
# resets only the failed pipeline scopes and leaves the service baseline alone (#182 note); F --rollback keeps the
# records.
# Linux (the box): bash test_install_soak.sh, beside install_soak.sh and the five tools.
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
TOOLS="soak_sampler.py soak_identity.py soak_declare.py soak_check.py restart_staggered.sh"
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
setup() {
  SB=$(mktemp -d); export SB
  mkdir -p $SB/bin $SB/lib $SB/cron.d $SB/home/rv4_soak_incoming $SB/home/rv4prod_records $SB/home/rv4_quality/health
  touch $SB/lib/stop_evidence.py $SB/lib/session_boot.py
  for t in $TOOLS; do
    sed -e "s#/home/ubuntu#$SB/home#g" -e "s#/usr/local/lib/rv4prod#$SB/lib#g" -e "s#/var/lib/rv4#$SB/var/rv4#g" \
      $HERE/$t > $SB/home/rv4_soak_incoming/$t
  done
  echo '{"x": 1}' > $SB/home/rv4_quality/health/service_baseline.json
  cat > $SB/home/rv4_quality/service_check.py <<'EOF'
import sys, os
d = os.environ["SB"] + "/home/rv4_quality/health"
if sys.argv[1:] == ["--baseline"]:
    open(d + "/service_baseline.json", "w").write('{"new": 1}')
    print("baseline: 23 running services")
else:
    print("services ok=False (m-index)"); sys.exit(2)
EOF
  cat > $SB/bin/systemctl <<'EOF'
#!/bin/bash
case "$1" in
  list-units) [ -e $SB/was_reset ] && echo "x.service loaded failed failed X" \
                || printf '%s\n' "run-rabc123.scope loaded failed failed A" "rv4-seg-838b93e3-2026102614-8b48.scope loaded failed failed B" "x.service loaded failed failed X";;
  reset-failed) echo "$2" >> $SB/reset_calls; touch $SB/was_reset;;
  *) exit 1;;
esac
EOF
  cat > $SB/bin/sudo <<'EOF'
#!/bin/bash
[ "$1" = -n ] && [ "$2" = -u ] && shift 3; exec "$@"
EOF
  chmod +x $SB/bin/*
  python3 - $HERE/install_soak.sh $SB <<'EOF'
import sys, re, hashlib, pathlib
src, sb = pathlib.Path(sys.argv[1]), sys.argv[2]
s = src.read_text()
for a, b in (("/home/ubuntu", f"{sb}/home"), ("/usr/local/lib/rv4prod", f"{sb}/lib"), ("/etc/cron.d", f"{sb}/cron.d"),
             ('[ "$(id -u)" = 0 ]', "true"), ("-o root -g root ", ""), ("/var/log/", f"{sb}/log_")):
    s = s.replace(a, b)
h = lambda f: hashlib.sha256(pathlib.Path(f"{sb}/home/rv4_soak_incoming/{f}").read_bytes()).hexdigest()
for tool in ("soak_sampler.py", "soak_identity.py", "soak_declare.py", "soak_check.py", "restart_staggered.sh"):
    s = re.sub(rf"({re.escape(tool)}\) echo )\S+;;", rf"\g<1>{h(tool)};;", s)
pathlib.Path(f"{sb}/install.sh").write_text(s)
EOF
}
inst() { PATH=$SB/bin:$PATH bash $SB/install.sh "$@" > $SB/out.txt 2>&1; echo $?; }
L() { echo $SB/home/rv4prod_records/install_soak; }
crons() { ls $SB/cron.d 2>/dev/null | sort | tr "\n" " "; }

echo "A: success"
setup; rc=$(inst)
check "exit 0, done, five tools, three cron files, a first sample and identity snapshot" \
  '[ "$rc" = 0 ] && [ -e $(L)/done ] && [ "$(ls $SB/lib | grep -cE "^(soak_|restart_)")" = 5 ] && [ "$(crons)" = "rv4-soak-check rv4-soak-identity rv4-soak-sampler " ] && ls $SB/home/rv4prod_records/soak/samples/samples_*.jsonl > /dev/null && ls $SB/home/rv4prod_records/soak/identity/current.json > /dev/null'
rm -rf $SB

echo "B: a tool is not the reviewed file -> STOP, nothing installed"
setup; echo "# x" >> $SB/home/rv4_soak_incoming/soak_check.py; rc=$(inst)
check "exit 1, no tool, no cron file" '[ "$rc" = 1 ] && [ ! -e $SB/lib/soak_check.py ] && [ -z "$(crons)" ]'
rm -rf $SB

echo "C: a cron file is already present -> STOP"
setup; echo x > $SB/cron.d/rv4-soak-check; rc=$(inst)
check "exit 1, no tool installed" '[ "$rc" = 1 ] && [ ! -e $SB/lib/soak_sampler.py ]'
rm -rf $SB

echo "D: the tools do not import -> everything removed"
setup; echo "raise SystemExit(3)" >> $SB/home/rv4_soak_incoming/soak_declare.py
python3 - $SB <<'EOF'
import sys, re, hashlib, pathlib
sb = sys.argv[1]; p = pathlib.Path(f"{sb}/install.sh"); s = p.read_text()
h = hashlib.sha256(pathlib.Path(f"{sb}/home/rv4_soak_incoming/soak_declare.py").read_bytes()).hexdigest()
p.write_text(re.sub(r"(soak_declare\.py\) echo )\S+;;", rf"\g<1>{h};;", s))
EOF
rc=$(inst)
check "exit 1, restored.ok, no tool, no cron file" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && [ ! -e $SB/lib/soak_declare.py ] && [ -z "$(crons)" ]'
rm -rf $SB

echo "E: --prep resets only the failed pipeline scopes and leaves the baseline alone"
setup; rc=$(inst); rc2=$(inst --prep)
P=$(ls -d $SB/home/rv4prod_records/soak/prep_* | head -1)
check "exit 0, the two pipeline scopes reset (not x.service), the units listed before and after, the baseline unchanged" \
  '[ "$rc2" = 0 ] && [ "$(sort $SB/reset_calls | tr "\n" " ")" = "run-rabc123.scope rv4-seg-838b93e3-2026102614-8b48.scope " ] && [ "$(wc -l < $P/failed_before.txt)" = 3 ] && [ "$(cat $P/failed_after.txt)" = "x.service loaded failed failed X" ] && grep -qx "{\"x\": 1}" $SB/home/rv4_quality/health/service_baseline.json && ! ls $SB/home/rv4_quality/health/service_baseline.before_soak_* > /dev/null 2>&1 && [ -e $P/done ] && grep -q "exit 2" $P/service_check.txt'
rm -rf $SB

echo "F: --rollback removes the cron files and the tools, keeps the records"
setup; rc=$(inst); rc2=$(inst --rollback)
check "exit 0, no cron file, no tool, samples kept" \
  '[ "$rc2" = 0 ] && [ -z "$(crons)" ] && [ ! -e $SB/lib/soak_check.py ] && ls $SB/home/rv4prod_records/soak/samples/samples_*.jsonl > /dev/null'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
