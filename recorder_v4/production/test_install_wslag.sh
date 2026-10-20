#!/bin/bash
# Offline harness for install_wslag.sh (QMS #157) in a sandbox (paths and pins set by sed): success; the sampler
# writes samples with read errors (undone); it writes nothing (undone); not the reviewed file; a file exists already;
# a recorder not active; less free disk; the apply phase killed after a change (undone again by the parent);
# the rollback's disable fails, a transitional state persists, pgrep fails, or a sampler process remains.
# Stubs: sudo, systemctl (enable --now starts a fake sampler that writes scripted samples), sleep, df, python3.
# Run from recorder_v4/production:  bash test_install_wslag.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
sha() { sha256sum "$1" | cut -c1-64; }
setup() {
  SB=$(mktemp -d); export SB
  I=$SB/home/rv4_wslag_incoming
  mkdir -p $SB/bin $I $SB/home/rv4prod_records $SB/lib $SB/var $SB/etc
  cp $HERE/ws_lag_sampler.py $HERE/rv4-wslag.service $I/
  echo inactive > $SB/wslag_state
  cat > $SB/bin/sudo <<'EOF'
#!/bin/bash
[ "$1" = -n ] && shift
if [ "$1" = install ]; then shift; a=(); while [ $# -gt 0 ]; do case $1 in -o|-g) shift 2;; *) a+=("$1"); shift;; esac; done
  exec install "${a[@]}"; fi
exec "$@"
EOF
  cat > $SB/bin/systemctl <<'EOF'
#!/bin/bash
echo "$*" >> $SB/systemctl.log
case "$1" in
  is-active) case "$2" in
               rv4-wslag.service) [ -e $SB/stuck ] && [ "$(cat $SB/wslag_state)" = inactive ] && echo deactivating \
                                    || cat $SB/wslag_state;;
               *) [ -e $SB/recorder_down ] && echo inactive || echo active;;
             esac;;
  is-enabled) [ "$(cat $SB/wslag_state)" = active ] && echo enabled || echo disabled;;
  daemon-reload) ;;
  enable) echo active > $SB/wslag_state
    [ -e $SB/no_samples ] && exit 0
    err='[]'; [ -e $SB/bad_samples ] && err='["recorder_v4 fd: PermissionError"]'
    f=$SB/var/rv4_wslag/wslag_20261020.jsonl; echo '{"k":"h","format":1}' > $f
    for k in $(seq 1 12); do
      echo "{\"k\":\"s\",\"err\":$err,\"u\":{\"recorder_v4\":{\"socks\":[[1,0,0,\"01\"]]},\"recorder_v4_aux\":{\"socks\":[]}}}" >> $f
    done;;
  disable) [ -e $SB/disable_fails ] && exit 1; echo inactive > $SB/wslag_state;;
esac
exit 0
EOF
  cat > $SB/bin/python3 <<'EOF'
#!/bin/bash
if [ -e $SB/kill_apply ] && [ "${2:-}" = - ]; then kill -9 $PPID; exit 1; fi
exec python "$@"
EOF
  printf '#!/bin/bash\nexit 0\n' > $SB/bin/sleep
  printf '#!/bin/bash\n[ -e $SB/pgrep_error ] && exit 2\n[ -e $SB/pgrep_match ] && exit 0\nexit 1\n' > $SB/bin/pgrep
  printf '#!/bin/bash\necho Avail; [ -e $SB/low_disk ] && echo 1000 || echo 20000000000\n' > $SB/bin/df
  chmod +x $SB/bin/*
  sed -e "s#/home/ubuntu#$SB/home#g" -e "s#/usr/local/lib/rv4prod#$SB/lib#g" -e "s#/var/lib/rv4_wslag#$SB/var/rv4_wslag#g" \
      -e "s#/etc/systemd/system/rv4-wslag.service#$SB/etc/rv4-wslag.service#g" -e "s#mkdir -p -m 700#mkdir -p#" \
      -e "s#^  ws_lag_sampler.py) echo [0-9a-zA-Z_]*;;#  ws_lag_sampler.py) echo $(sha $I/ws_lag_sampler.py);;#" \
      -e "s#^  rv4-wslag.service) echo [0-9a-zA-Z_]*;;#  rv4-wslag.service) echo $(sha $I/rv4-wslag.service);;#" \
      $HERE/install_wslag.sh > $SB/install.sh
}
inst() { PATH=$SB/bin:$PATH bash $SB/install.sh > $SB/out.txt 2>&1; echo $?; }
L() { echo $SB/home/rv4prod_records/install_wslag; }
gone() { [ ! -e $SB/lib/ws_lag_sampler.py ] && [ ! -e $SB/etc/rv4-wslag.service ] && [ ! -e $SB/var/rv4_wslag ] \
  && [ "$(cat $SB/wslag_state)" = inactive ]; }

echo "A: success"
setup; rc=$(inst)
check "exit 0, done, files in place, the unit enabled and active" '[ "$rc" = 0 ] && [ -e $(L)/done ] && cmp -s $I/ws_lag_sampler.py $SB/lib/ws_lag_sampler.py && cmp -s $I/rv4-wslag.service $SB/etc/rv4-wslag.service && [ "$(cat $SB/wslag_state)" = active ] && grep -q "^enable --now rv4-wslag.service" $SB/systemctl.log'
check "the check reported the samples" 'grep -q "12 samples" $(L)/check.out'
rm -rf $SB

echo "B: samples with read errors -> undone, samples kept in the run's records"
setup; touch $SB/bad_samples; rc=$(inst)
check "exit 1, restored.ok, nothing left, the unit disabled" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && gone && grep -q "^disable --now rv4-wslag.service" $SB/systemctl.log && [ -e $(L)/wslag.added_by_run/wslag_20261020.jsonl ]'
rm -rf $SB

echo "C: no samples -> undone"
setup; touch $SB/no_samples; rc=$(inst)
check "exit 1, restored.ok, nothing left" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && gone && grep -q "within 40 s" $(L)/stopped.txt'
rm -rf $SB

echo "D: not the reviewed file -> STOP before any change"
setup; echo "# x" >> $I/rv4-wslag.service; rc=$(inst)
check "exit 1, nothing changed" '[ "$rc" = 1 ] && gone && [ ! -e $(L)/mutated ]'
rm -rf $SB

echo "E: a file exists already -> STOP"
setup; echo old > $SB/lib/ws_lag_sampler.py; rc=$(inst)
check "exit 1, the existing file kept, no mutation" '[ "$rc" = 1 ] && [ "$(cat $SB/lib/ws_lag_sampler.py)" = old ] && [ ! -e $(L)/mutated ]'
rm -rf $SB

echo "F: a recorder is not active -> STOP"
setup; touch $SB/recorder_down; rc=$(inst)
check "exit 1, nothing changed" '[ "$rc" = 1 ] && gone && [ ! -e $(L)/mutated ]'
rm -rf $SB

echo "G: less than 9 GB free -> STOP"
setup; touch $SB/low_disk; rc=$(inst)
check "exit 1, nothing changed" '[ "$rc" = 1 ] && gone && grep -q "9 GB" $(L)/stopped.txt'
rm -rf $SB

echo "H: the apply phase is killed at its check, after every change -> undone again by the parent"
setup; touch $SB/kill_apply; rc=$(inst)
check "exit 1, restored.ok, nothing left, recovery recorded" '[ "$rc" = 1 ] && [ -e $(L)/restored.ok ] && gone && grep -q "without a verified restore" $(L)/stopped.txt'
rm -rf $SB

echo "I: the rollback's disable fails -> nothing moved or removed, no restored.ok (#157r1 R3)"
setup; touch $SB/bad_samples $SB/disable_fails; rc=$(inst)
check "exit 1, no restored.ok, files and state kept, RESTORE INCOMPLETE" '[ "$rc" = 1 ] && [ ! -e $(L)/restored.ok ] && [ -e $SB/lib/ws_lag_sampler.py ] && [ -e $SB/var/rv4_wslag ] && grep -q "disable --now failed" $(L)/stopped.txt && grep -q "RESTORE INCOMPLETE" $SB/out.txt'
rm -rf $SB

echo "J: the unit stays in a transitional state -> no restored.ok"
setup; touch $SB/bad_samples $SB/stuck; rc=$(inst)
check "exit 1, no restored.ok, not verified stopped" '[ "$rc" = 1 ] && [ ! -e $(L)/restored.ok ] && grep -q "not verified stopped" $(L)/stopped.txt'
rm -rf $SB

echo "K: pgrep itself fails during the rollback -> fail closed, no restored.ok (#157r2 R3)"
setup; touch $SB/bad_samples $SB/pgrep_error; rc=$(inst)
check "exit 1, no restored.ok, pgrep failure recorded, files kept" '[ "$rc" = 1 ] && [ ! -e $(L)/restored.ok ] && grep -q "pgrep failed (exit 2)" $(L)/stopped.txt && [ -e $SB/lib/ws_lag_sampler.py ]'
rm -rf $SB

echo "L: a sampler process is still found -> not verified stopped, no restored.ok"
setup; touch $SB/bad_samples $SB/pgrep_match; rc=$(inst)
check "exit 1, no restored.ok" '[ "$rc" = 1 ] && [ ! -e $(L)/restored.ok ] && grep -q "not verified stopped" $(L)/stopped.txt'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
