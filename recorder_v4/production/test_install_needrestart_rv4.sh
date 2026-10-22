#!/bin/bash
# Harness for install_needrestart_rv4.sh (QMS #167), on the box, in a sandbox: the installer with its target, incoming
# and records paths moved into the sandbox and the check pointed at a copy of the box's needrestart.conf; a sudo stub
# runs install (without the owner flags), sha256sum and rm as the user, and a needrestart stub prints its version
# line or fails ($SB/nr_fails).
#   I1  success: the target is the pinned file, done, the check shows both recorders 0;
#   I2  not the reviewed file: STOP, no target, nothing changed;
#   I3  the target already exists: STOP, the existing file untouched;
#   I4  needrestart -r l -b fails after the install: the target removed again, removed.ok, the check as before;
#   I5  a second run (the records directory exists): STOP before anything else.
# Run on the box from recorder_v4/production:  bash test_install_needrestart_rv4.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
setup() {
  SB=$(mktemp -d); export SB
  mkdir -p $SB/in $SB/conf.d $SB/bin $SB/records
  cp /etc/needrestart/needrestart.conf $SB/needrestart.conf
  cp $HERE/needrestart_rv4.conf $HERE/check_needrestart_rv4.sh $SB/in/
  sed -e "s#/etc/needrestart/conf.d/rv4_recorders.conf#$SB/conf.d/rv4_recorders.conf#" \
      -e "s#/home/ubuntu/rv4_nr_incoming#$SB/in#" -e "s#/home/ubuntu/rv4prod_records#$SB/records#" \
      -e "s#bash \$I/check_needrestart_rv4.sh#bash \$I/check_needrestart_rv4.sh $SB/needrestart.conf $SB/conf.d#g" \
      $HERE/install_needrestart_rv4.sh > $SB/install.sh
  grep -q "^I=$SB/in; T=$SB/conf.d/rv4_recorders.conf" $SB/install.sh || { echo "sandbox rewrite failed"; exit 1; }
  cat > $SB/bin/sudo <<'EOF'
#!/bin/bash
[ "$1" = -n ] && shift
case $1 in
  install) exec install -m 644 "${@: -2:1}" "${@: -1}";;
  needrestart) [ -e $SB/nr_fails ] && { echo "needrestart: error"; exit 1; }; echo "NEEDRESTART-VER: 3.6"; exit 0;;
  *) exec "$@";;
esac
EOF
  chmod +x $SB/bin/sudo
}
inst() { PATH=$SB/bin:$PATH bash $SB/install.sh > $SB/out.txt 2>&1; echo $?; }
T() { echo $SB/conf.d/rv4_recorders.conf; }
R=install_needrestart_rv4

echo "I1: success"
setup; rc=$(inst)
check "exit 0, done, the pinned file, both recorders 0" '[ "$rc" = 0 ] && [ -e $SB/records/$R/done ] && cmp -s $HERE/needrestart_rv4.conf $(T) && grep -qx "recorder_v4.service 0 1" $SB/records/$R/after.txt && grep -qx "recorder_v4_aux.service 0 1" $SB/records/$R/after.txt'
echo "I5: a second run"
rc=$(inst)
check "STOP at the records directory, the target unchanged" '[ "$rc" = 1 ] && grep -q "exists or cannot be created" $SB/out.txt && cmp -s $HERE/needrestart_rv4.conf $(T)'
rm -rf $SB

echo "I2: not the reviewed file"
setup; echo "# x" >> $SB/in/needrestart_rv4.conf; rc=$(inst)
check "STOP, no target" '[ "$rc" = 1 ] && grep -q "not the reviewed file" $SB/out.txt && [ ! -e $(T) ]'
rm -rf $SB

echo "I3: the target already exists"
setup; echo "# someone else" > $(T); rc=$(inst)
check "STOP, the existing file untouched" '[ "$rc" = 1 ] && grep -q "already exists" $SB/out.txt && [ "$(cat $(T))" = "# someone else" ]'
rm -rf $SB

echo "I4: needrestart fails after the install"
setup; touch $SB/nr_fails; rc=$(inst)
check "exit 1, the target removed, removed.ok, the check as before" '[ "$rc" = 1 ] && [ ! -e $(T) ] && [ -e $SB/records/$R/removed.ok ] && cmp -s $SB/records/$R/before.txt $SB/records/$R/after_removal.txt'
rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
