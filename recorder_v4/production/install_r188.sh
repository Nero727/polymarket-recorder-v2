#!/bin/bash
# QMS #188 (design APPROVE WITH CHANGES R1-R4; the soak of T0 2026-11-05 failed by its own rules), replaces:
#   /usr/local/lib/rv4prod (root, 644):
#     soak_sampler.py  R1: each unit's state with its own query's start q0 and end q1 and systemd's
#                      StateChangeTimestamp (`since`);
#     soak_check.py    R1: a non-active observation is exempt only when its state began at or after one of that unit's
#                      own verified planned restarts' issue record (before the stop command), on any day, and was
#                      seen by that window's end; observations by their own query start; the label scopes in the OOM
#                      and pipeline-scope sets;
#     soak_declare.py  R2: working_set.max_stage_s.g10 3000; cpu_quota_pct; oom_scopes with the label scopes;
#     aux_mem_watch.py #188r1 R1: a fresh intent_t after the restart checks, fsynced in planned_start before the
#                      restart command and carried into planned (soak_check's aux waiver starts there);
#   /home/ubuntu/rv4_quality (ubuntu):
#     segments_unit.py (644)         R2: G10_MAX_S 1800 -> 3000, segments CPUQuota 50 -> 100 %; R3: each stage's own
#                                    failed scope reset only after its durable record (a scope_reset record);
#     union_windows_hourly.sh (755)  CPUQuota 50 -> 100 %; R3: its own failed scope reset after the logged outcome;
#     eligibility_run.sh (755)       P3: RuntimeMaxSec 300 -> 900 for both scopes; R3: named scopes (rv4-elig-,
#                                    rv4-summ-), a failed one logged first, then only it reset.
# Then, once: systemctl reset-failed of exactly the five scopes the failed soak left in the failed state (three G10
# scopes of 2026-11-05 killed at 1800 s; the eligibility runs of 11-06 and 11-08 03:00 killed at 300 s), each
# recorded first (its systemctl show).  Their failures stay in segments/decisions.jsonl, the journal and the soak's
# daily journal copies.  No recorder, unit file or schedule change.  The #186 pattern: THIS process holds fd 7 =
# $Q/.heavy.lock (the worker's G10 and segments and the union runner take it) and fd 5 = aux_mem_watch's lock
# (/var/lib/rv4_auxwatch/.lock, as install_main_rev7.sh and restart_staggered.sh do) from before the first change
# until it exits; pinned old and new files, every replaced file backed up and verified; on any failure the old files are
# restored and verified.  --rollback restores the six files under the same lock (the reset of the five scopes is a
# state change of systemd only and is not undone).
# The workstation first copies the six files and this script into /home/ubuntu/rv4_r188_incoming/.
# Run as root: bash /home/ubuntu/rv4_r188_incoming/install_r188.sh [--rollback | --recover]
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_r188_incoming; Q=/home/ubuntu/rv4_quality; RL=/usr/local/lib/rv4prod
L=/home/ubuntu/rv4prod_records/install_r188
LOCK_WAIT=${LOCK_WAIT:-3600}
FILES="soak_sampler.py soak_check.py soak_declare.py aux_mem_watch.py segments_unit.py union_windows_hourly.sh
eligibility_run.sh"
WL=/var/lib/rv4_auxwatch/.lock
RESET="rv4-g10-21268ad9-2026110514-db4f942d455b.scope rv4-g10-21268ad9-2026110515-adb0b051a0bb.scope
rv4-g10-21268ad9-2026110516-856704c3fd58.scope run-r1706728e80cf4d7a928a01e206114274.scope
run-r76ae17e15d5c47a5b5fb011ec46bb237.scope"
dir() { case $1 in soak_*|aux_mem_watch.py) echo $RL;; *) echo $Q;; esac; }
own() { case $1 in soak_*|aux_mem_watch.py) echo root;; *) echo ubuntu;; esac; }
mode() { case $1 in *.sh) echo 755;; *) echo 644;; esac; }
old() { case $1 in
  soak_sampler.py) echo eb2b6cf94b77535e1206af13c509f78c8149b2fd2f5f69c9293d061212f40bea;;
  soak_check.py) echo 3171480ac3149015c54f81130686aa4bcd7aeb3ff4df04caf7445a907513cbc8;;
  soak_declare.py) echo 795c90c62aa495a2ff61981b55dcde011d98a8a0f0752a68122596cdf1e9fd51;;
  aux_mem_watch.py) echo c96c2564005cfbc62c8b6c74aa5be4523ff389a175bbecf9721a4e663dc0ab87;;
  segments_unit.py) echo a4545b9fe255682801d85d09a9860f2430e37d5712684ebf34ccc537c099065b;;
  union_windows_hourly.sh) echo 31dd2f827c960b50279e1798877aefcc0974b0d78ed0c24774de79e60e1c1f57;;
  eligibility_run.sh) echo c1c0a170e9f9f4813427433267f69f3040cc527363d8f5f33b827d1c2ae9e510;;
  esac; }
new() { case $1 in
  soak_sampler.py) echo 0b9edfa511f55295a01767499703bcf363a35c5d7e7fa5b9cca169c34c2bf72e;;
  soak_check.py) echo 5b14d4197f8e2eb0cfec03c0784e209a0543ba37acb5cbd58748176c14b77818;;
  soak_declare.py) echo 286352bca42f3cce83b5ee45a613c0fab9b20e4c0dd1af4d2c148ad3189672f5;;
  aux_mem_watch.py) echo f47826969ac75b030ad5883d2877764753c355b5854f6c56e877a8cb2e97ca52;;
  segments_unit.py) echo 0462b72078f23abf53dea5944bd451eb459fb35599548e836595844e4da984a6;;
  union_windows_hourly.sh) echo 332384c236ec9cd9903e61cb37ffa3dead5299ebbe6f597044ee04729aa7a376;;
  eligibility_run.sh) echo c0a02d4c6337a3d8f9c5afb70939c8fa568fa409564f63c520d0c3018a9508b1;;
  esac; }
[ "$(id -u)" = 0 ] || { echo "STOP: run as root" >&2; exit 1; }
sha() { sha256sum "$1" | cut -c1-64; }

take_lock() {           # fd 7 and fd 5 (see above); inherited ones are re-checked
  { : >&7; } 2>/dev/null || exec 7>>$Q/.heavy.lock || return 1
  flock -w $LOCK_WAIT 7 || return 1
  { : >&5; } 2>/dev/null || exec 5>>$WL || return 1
  flock -w $LOCK_WAIT 5 || return 1
}
restore() {
  local ok=1 f d
  if [ -e $L/mutated ]; then
    for f in $(tac $L/mutated); do
      d=$(dir $f)
      cp -p $L/$f.before $d/.$f.restore && mv -f $d/.$f.restore $d/$f && [ "$(sha $d/$f)" = "$(old $f)" ] || ok=0
    done
  fi
  [ $ok = 1 ] && date -u +%FT%TZ > $L/restored.ok
}
die() {
  echo "STOP: $*" >&2; echo "$*" >> $L/stopped.txt
  restore || true
  [ -e $L/restored.ok ] && echo "the old files are back; a rerun may follow" >&2 || echo "RESTORE INCOMPLETE: see $L" >&2
  exit 1
}
if [ "${1:-}" = --recover ]; then
  take_lock || { echo "STOP: the lock was not obtained for the recovery; nothing changed" >&2; exit 1; }
  restore && exit 0
  exit 1
fi
if [ "${1:-}" = --rollback ]; then
  [ -e $L/done ] && [ ! -e $L/rolled_back.ok ] || { echo "STOP: no installed run in $L to roll back" >&2; exit 1; }
  take_lock || { echo "STOP: the lock was not obtained; nothing changed" >&2; exit 1; }
  date +%s%N > $L/rollback_locked_at
  rm -f $L/restored.ok
  restore && { date -u +%FT%TZ > $L/rolled_back.ok; echo "rolled back: the old files are back"; exit 0; }
  echo "ROLLBACK INCOMPLETE: see $L" >&2; exit 1
fi
if [ "${1:-}" = --locked ]; then
  flock -n 7 && flock -n 5 || { echo "STOP: the worker does not hold the inherited locks" >&2
    echo "the worker did not hold the lock" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok; exit 1; }
  for f in $FILES; do
    if [ "$(sha $(dir $f)/$f)" != "$(old $f)" ]; then
      echo "STOP: $f changed (re-checked inside the lock); nothing changed" >&2
      echo "$f changed (inside the lock)" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok; exit 1
    fi
  done
  trap 'die "interrupted by a signal"' INT TERM HUP
  trap '[ -e $L/done ] || [ -e $L/stopped.txt ] || die "unexpected exit"' EXIT
  for f in $FILES; do
    d=$(dir $f)
    cp -p $d/$f $L/$f.tmp && cmp -s $d/$f $L/$f.tmp && mv $L/$f.tmp $L/$f.before || die "backup of $f"
    echo $f >> $L/mutated || die "record of $f"
    install -m $(mode $f) -o $(own $f) -g $(own $f) $I/$f $d/.$f.new && mv -f $d/.$f.new $d/$f \
      && [ "$(sha $d/$f)" = "$(new $f)" ] || die "installing $f"
  done
  ( cd /tmp && /usr/bin/python3 -I -c "import sys; sys.path[:0] = [sys.argv[1], sys.argv[2]]
import soak_sampler as SS, soak_check as C, soak_declare as SD, segments_unit as U, aux_mem_watch as A
assert 'intent_t' in open(A.__file__).read() and callable(A.run_once) and callable(U.reset_rec)
assert callable(SS.since_t) and callable(C.planned_obs) and C.PIPELINE_UNITS.match('rv4-elig-1.scope')
assert SD.CRITERIA['f3']['working_set']['max_stage_s']['g10'] == 3000
assert U.G10_MAX_S == 3000 and U.STAGE_CPU_PCT == 100 and callable(U.reset_own)" $RL $Q ) \
    || die "the new Python files do not import"
  for f in union_windows_hourly.sh eligibility_run.sh; do bash -n $Q/$f || die "syntax of $f"; done
  date -u +%FT%TZ > $L/done
  exit 0
fi
ts=$(date -u +%Y%m%dT%H%M%SZ)
if [ -e $L ]; then
  [ -e $L/restored.ok ] && [ ! -e $L/done ] || { echo "STOP: $L exists and is not a restored failed run" >&2; exit 1; }
  mv $L $L.failed_$ts || { echo "STOP: cannot move the failed run's records aside" >&2; exit 1; }
fi
mkdir -p -m 700 $L || exit 1
stop() { echo "STOP: $*" >&2; echo "$*" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok; exit 1; }   # nothing changed
for f in $FILES; do
  [ "$(sha $I/$f)" = "$(new $f)" ] || stop "$f is not the reviewed file"
  case $f in
    *.py) /usr/bin/python3 -I -c "import ast, sys; ast.parse(open(sys.argv[1]).read())" $I/$f || stop "syntax of $f";;
    *.sh) bash -n $I/$f || stop "syntax of $f";;
  esac
  [ "$(sha $(dir $f)/$f)" = "$(old $f)" ] || stop "the installed $f is not the expected version"
done
take_lock || stop "the locks were not obtained within ${LOCK_WAIT} s; nothing changed"
date +%s%N > $L/locked_at                       # from here until this process exits, the lock is ours
SELF=$(readlink -f "$0")
bash "$SELF" --locked                           # inherits fd 7: a killed worker cannot release it
rc=$?
if [ -e $L/done ]; then
  for u in $RESET; do                           # once, recorded first; only these exact scopes, only if failed
    systemctl show $u -p Id -p ActiveState -p Result -p InactiveEnterTimestamp > $L/reset_$u.txt 2>&1
    if grep -qx "ActiveState=failed" $L/reset_$u.txt; then
      systemctl reset-failed $u && echo "$u reset" >> $L/reset.txt || echo "$u reset FAILED" >> $L/reset.txt
    else
      echo "$u not failed; left alone" >> $L/reset.txt
    fi
  done
  systemctl list-units --state=failed --no-legend --plain > $L/failed_after.txt 2>&1
  echo "QMS #188 installed; records in $L"; exit 0
fi
if [ -e $L/mutated ] && [ ! -e $L/restored.ok ]; then
  echo "the locked phase ended after a change without a verified restore (exit $rc)" >> $L/stopped.txt
  bash "$SELF" --recover                        # still under this process's lock
  [ -e $L/restored.ok ] || echo "RESTORE INCOMPLETE: see $L" >&2
  exit 1
fi
[ -e $L/stopped.txt ] && exit 1
echo "STOP: the locked phase did not run or changed nothing (exit $rc); nothing changed" >&2
echo "locked phase without a change (exit $rc)" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok
exit 1
