#!/bin/bash
# Harness for check_needrestart_rv4.sh and the drop-in (QMS #167), on the box against a copy of the box's own
# /etc/needrestart/needrestart.conf (its conf.d loop pointed at a sandbox directory):
#   N1  no drop-in: both recorders "default 0" (restarted automatically), cron "default 0";
#   N2  the drop-in: both recorders "0 1" (exactly one matching pattern, so needrestart's hash-order first match is
#       deterministic), cron unchanged;
#   N3  a drop-in that does not parse: the check exits non-zero (needrestart itself would die on it);
#   N4  look-alike unit names (recorder_v4x.service, recorder_v4_aux2.service) are not matched.
# Run on the box from recorder_v4/production:  bash test_needrestart_rv4.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
SB=$(mktemp -d); mkdir $SB/conf.d; cp /etc/needrestart/needrestart.conf $SB/needrestart.conf
C() { bash $HERE/check_needrestart_rv4.sh $SB/needrestart.conf $SB/conf.d; }

echo "N1: no drop-in"
out=$(C); rc=$?
check "both recorders default, cron default" '[ $rc = 0 ] && [ "$out" = "$(printf "recorder_v4.service default 0\nrecorder_v4_aux.service default 0\ncron.service default 0")" ]'

echo "N2: the drop-in"
cp $HERE/needrestart_rv4.conf $SB/conf.d/rv4_recorders.conf
out=$(C); rc=$?
check "both recorders 0 with one pattern each, cron default" '[ $rc = 0 ] && [ "$out" = "$(printf "recorder_v4.service 0 1\nrecorder_v4_aux.service 0 1\ncron.service default 0")" ]'

echo "N3: a drop-in that does not parse"
echo '$nrconf{override_rc}{qr(^x)} = ' > $SB/conf.d/zz_broken.conf
C > /dev/null 2>&1; rc=$?
check "the check exits non-zero" '[ $rc != 0 ]'
rm $SB/conf.d/zz_broken.conf

echo "N4: look-alike unit names"
out=$(perl -e 'our %nrconf; eval do { local (@ARGV, $/) = ($ARGV[0]); <> }; die $@ if $@;
  for my $s (qw(recorder_v4x.service recorder_v4_aux2.service xrecorder_v4.service)) {
    my $n = grep { $s =~ /$_/ } keys %{$nrconf{override_rc}}; print "$s $n\n" }' $HERE/needrestart_rv4.conf)
check "none matched" '[ "$out" = "$(printf "recorder_v4x.service 0\nrecorder_v4_aux2.service 0\nxrecorder_v4.service 0")" ]'

rm -rf $SB
[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
