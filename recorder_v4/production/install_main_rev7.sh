#!/bin/bash
# E0 (DESIGN_SOAK.md, QMS #180r1): the main recorder to rev 7, in place.  /home/ubuntu/rv4 is the main recorder's
# runtime only (the readers use /home/ubuntu/rv4_7b).  It becomes rv4_7b without the two aux files: six files take
# rv4_7b's pinned bytes, and SHA256SUMS becomes rv4_7b's manifest without rv4_aux.py and test_rv4_aux.py.  No unit,
# argument, session_boot ENTRY or schedule change.  Then ONE planned restart of recorder_v4 through
# stop_evidence.py --restart (L, G): S2's stop is gated with the rev6e allowlist (E0 step 6), and the new session must
# be observed capturing.
# Serialized against aux_mem_watch (180r1-R2): its lock (/var/lib/rv4_auxwatch/.lock, fd 5) is held from before the
# first change until this process exits.  The E0 step-4 rechecks run under it, inside --restart, immediately before the
# stop: the aux's LIVE lifecycle bound to the boot, its capture, its last coverage hour ok (#181-R1), the window minute,
# the night hours and the disk margin.
# Exit: 0 restarted and gated, the transition PENDING its verification; 1 STOP (nothing changed, or the files restored
# without a restart); 2 G failed, the new session's code is not rev 7, or it was not observed within 5 min (after the
# restart: a recorder fault, reported; the files stay rev 7); 4 the new session was not observed capturing (reported).
# Whether a stop was issued is decided by the operation record's durable stages and the main's recorded lifecycle
# (boot, PID, start ticks), never by its InvocationID (#181-R4).  After an issued stop nothing is restored: the main
# is started by stop_evidence.py --recover if it is not active, and the run is reported.
# --verify: after the new main session's first coverage hour is written (its hour + 1 h 12 min), the transition is
# done only when that hour lists the session `ok` (exit 0); 5 = not written yet; 2 = not ok.
# --rollback (after a successfully gated transition, transition_pending, whether its verification is pending, failed
# or done; #181r1-R4): rev6e's files back and one gated restart (a rev 7 stop: the full G, no waiver).  E0 is never
# marked done to enable it, and the failure evidence stays.  Each attempt is its own directory rollbacks/<n>, created
# under the watch lock before any change and never overwritten (#181r2-R1, #181r3-R2).  It is resolved as rolled_back
# (then rolled_back.ok), or as nostop only when no stop was issued and the main's lifecycle is unchanged and active,
# checked BEFORE rev 7 is put back and again after (#181r3-R1).  Otherwise it stays unresolved and the files are left
# as they are.  An unresolved attempt blocks --verify and any further --rollback (both take the same lock).
# Recovery: the installer runs stop_evidence.py --recover after a failed attempt it survives; after the installer's own
# kill, the stop_evidence cron's recovery of incomplete operations applies.  --recover: after a run that ended between its first change and
# its restart, the old files back (no restart).
# The workstation first copies this script into /home/ubuntu/rv4_e0_incoming/.
# Run as root: bash /home/ubuntu/rv4_e0_incoming/install_main_rev7.sh [--verify | --rollback | --recover]
set -u -o pipefail
umask 022
R=/home/ubuntu/rv4; P=/home/ubuntu/rv4_7b; L=/home/ubuntu/rv4prod_records/install_main_rev7
SE=/usr/local/lib/rv4prod/stop_evidence.py; WL=/var/lib/rv4_auxwatch/.lock; SBD=/var/lib/rv4_sessionboot
ST=/var/lib/rv4_stopev; RAW=/srv/rv4prod/raw; CRON=/etc/cron.d/rv4-stop-evidence
COV=/home/ubuntu/rv4_quality/coverage; PROC=/proc
S2=1792650853_838b93e3
LOCK_WAIT=${LOCK_WAIT:-600}
FILES="make_v4.py raw_replay.py test_recorder_v4.py book_poller.py raw_capture.py recorder_v4_proposed.py"
SE_PIN=e0714e8313b205041fec41ed6576480aecb36221d7243aa154cbcedd9902235b
P_SUMS=567e8c36d894cf81e821c2594a9aeb395b11ffdcfd81fddc51fcfe83c82c86d1
REF=72b08394b764673dcf0366f8fa3865e78b3a03fa1eab2665301404a60234810c
PRE="--coverage-dir $COV --window-min 4-9 --avoid 00:00-03:30 --min-free-bytes 8000000000"
old() { case $1 in
  recorder_v4_proposed.py) echo bc2d6058d7dc657a716fb73ef1e292cd6feafcff2cfc571c027896bf53cfb30b;;
  raw_capture.py) echo fc16fd6a9a948cbc724f9494ab1c1370c5d02293623f75b237425a547aea02fa;;
  book_poller.py) echo f35ec39ee9ca4a941d55f9e9dfc3964acce3139107e8e1f9305157e2f3497dfc;;
  make_v4.py) echo af796343f7c0f21c99d0ca28d06224c8721ee105910580653f4b1a15263f2348;;
  raw_replay.py) echo b2f67714bfef12b193e4be9bc7a420f65b33f8a0c62b18672ba0b1e0906972fc;;
  test_recorder_v4.py) echo 7bd8a87bd5627e22c32ad2d9ce71b5146d703f19ed59dd2285859f076b1a0a20;;
  SHA256SUMS) echo 09b5e4378097f11acc9ba2dcc38dc6f8b642e1fc8160967501eb50579a0fa94a;;
  esac; }
new() { case $1 in
  recorder_v4_proposed.py) echo dd6d87260615e4fbbbd17fbe494001c5e53aa7b4f87ddd532ca806b05cba762b;;
  raw_capture.py) echo 94afcf9b4c7ae31955cc2c51e617add3323c9035ba642bf855c59f290bd7ba12;;
  book_poller.py) echo 63bae580e56bff69e0768cc95919036ab4fc9aba3099a36b21f8ef509fac3e6a;;
  make_v4.py) echo 5aa44d4fcd783cb73147e8e1dbf58677361561d13e00be858357fa6a125b394d;;
  raw_replay.py) echo 3c2aa9d58dd531cebead3d1db83d3e230bc194f119fc0cabf67c2e944b8ef284;;
  test_recorder_v4.py) echo 07cd939575d7063231e7ce14290f1b205f876d2cd69e3b8159308ccccbf080db;;
  SHA256SUMS) echo 761704717659dc60ff884bcf1fccab4f560bfb06ee0fdc53a0766ff58198e054;;
  esac; }
[ "$(id -u)" = 0 ] || { echo "STOP: run as root" >&2; exit 1; }
sha() { sha256sum "$1" | cut -c1-64; }
ts() { date -u +%Y%m%dT%H%M%SZ; }
at() {                                  # $1 old|new: every file and SHA256SUMS of $R at those pins
  local f; for f in $FILES SHA256SUMS; do [ "$(sha $R/$f)" = "$($1 $f)" ] || return 1; done
}
put() {                                 # $1 old|new; $2 source dir of the files (backups or $P): atomic per file
  local f src
  for f in $FILES; do
    src=$2/$f; [ "$2" = "$L" ] && src=$L/$f.before
    install -m 644 -o ubuntu -g ubuntu $src $R/.$f.new && mv -f $R/.$f.new $R/$f || return 1
  done
  if [ "$1" = new ]; then
    grep -v ' \*rv4_aux.py$' $P/SHA256SUMS | grep -v ' \*test_rv4_aux.py$' > $R/.SHA256SUMS.new || return 1
  else
    cp $L/SHA256SUMS.before $R/.SHA256SUMS.new || return 1
  fi
  chown ubuntu:ubuntu $R/.SHA256SUMS.new && chmod 644 $R/.SHA256SUMS.new && mv -f $R/.SHA256SUMS.new $R/SHA256SUMS \
    && at $1 && (cd $R && sha256sum -c --strict --quiet SHA256SUMS) > /dev/null
}
imports() {                             # the unit's interpreter loads the package ($1 old|new)
  local want=2.0; [ "$1" = new ] && want=10.0
  ( cd /tmp && $R/.venv/bin/python -B -I -c "import sys; sys.path.insert(0, sys.argv[1])
import raw_capture, book_poller, ref_meta_outcome, recorder_v4_proposed as m
assert float(getattr(m, 'STOP_FEED_S', 2.0)) == float(sys.argv[2])" $R $want )
}
aux_session() {                         # the aux's one observed session in session_boot's newest record
  python3 -I -c "import json, sys, glob
f = sorted(glob.glob(sys.argv[1] + '/session_boot_*.jsonl'))[-1]
rec = json.loads(open(f, 'rb').read().split(b'\n')[:-1][-1])
u = rec['units']['recorder_v4_aux']; s = u.get('sessions') or []
assert u['status'] == 'observed' and len(s) == 1 and s[0].startswith('second/session_')
print(s[0][len('second/session_'):])" $SBD
}
sources() {                             # $1 session, $2 old|new: its manifest's sources_sha256 are those pins
  python3 -I -c "import json, sys
m = json.load(open(sys.argv[1] + '/dev/session_' + sys.argv[2] + '/session_manifest.json'))
want = dict(zip(['recorder_v4_proposed.py', 'raw_capture.py', 'book_poller.py', 'ref_meta_outcome.py'], sys.argv[3:]))
sys.exit(0 if m.get('sources_sha256') == want else 1)" $RAW $1 $($2 recorder_v4_proposed.py) $($2 raw_capture.py) \
    $($2 book_poller.py) $REF
}
l_running() {                           # L installed at its pin and observing (a lifecycle record within 3 min)
  [ "$(sha $SE)" = "$SE_PIN" ] && [ -e $CRON ] && python3 -I -c "import glob, sys, time
f = sorted(glob.glob(sys.argv[1] + '/lifecycle_*.jsonl'))
import os; sys.exit(0 if f and time.time() - os.path.getmtime(f[-1]) < 3700 else 1)" $ST
}
take_watch_lock() { exec 5>>$WL || return 1; flock -w $LOCK_WAIT 5; }
lifecycle() {                           # the main's boot, PID and start ticks now
  python3 -I -c "import sys
pid, proc = int(sys.argv[1]), sys.argv[2]
boot = open(proc + '/sys/kernel/random/boot_id').read().strip()
try:
    ticks = open(f'{proc}/{pid}/stat').read().rsplit(')', 1)[1].split()[19] if pid > 0 else '-'
except OSError:
    ticks = '-'
print(boot, pid, ticks)" "$(systemctl show -p MainPID --value recorder_v4)" $PROC
}
stop_issued() {                         # $1 (default restart.json): its operation record says a stop was issued, or
  local r=${1:-$L/restart.json}         # it cannot be read (assume so)
  [ -e $r ] || return 1
  python3 -I -c "import json, sys
sys.exit(0 if any(s.get('stage') == 'stop_issued' for s in json.load(open(sys.argv[1]))['stages']) else 3)" $r
  case $? in 3) return 1;; *) return 0;; esac         # an unreadable record counts as issued
}
field() { python3 -I -c "import json, sys; print(json.load(open(sys.argv[1])).get(sys.argv[2]))" "$1" "$2"; }
RB=$L/rollbacks
attempts_nostop() {                     # every rollback attempt so far is resolved as stopping nothing
  local d
  for d in $RB/*/; do [ -d "$d" ] || continue; [ -e "$d/nostop" ] || return 1; done
  return 0
}
recover_main() {                        # a stop was (or may have been) issued: never restore; start the main if needed
  echo "a stop may have been issued: no restore; stop_evidence.py --recover" >> $L/stopped.txt
  python3 -I $SE --recover > $L/recover.json 2>&1
  systemctl is-active --quiet recorder_v4 && echo "the main is active" >> $L/stopped.txt \
    || echo "RECOVERY NEEDED: the main is not active" >> $L/stopped.txt
}
restore() {                             # the backups back, verified (no restart)
  [ -e $L/mutated ] || { date -u +%FT%TZ > $L/restored.ok; return 0; }
  put old $L && imports old && date -u +%FT%TZ > $L/restored.ok
}

if [ "${1:-}" = --verify ]; then         # #181-R1: done only after the new session's first coverage hour is ok
  take_watch_lock || { echo "STOP: aux_mem_watch's lock not obtained" >&2; exit 1; }   # never inside a rollback
  [ -e $L/transition_pending ] && [ ! -e $L/done ] && [ ! -e $L/rolled_back.ok ] \
    || { echo "STOP: no pending transition in $L" >&2; exit 1; }
  attempts_nostop || { echo "STOP: a rollback attempt in $RB is not resolved as stopping nothing; E0 cannot be" \
                            "verified" >&2; exit 1; }                                  # #181r2-R1, #181r3-R2
  at new || { echo "STOP: the main's package is not rev 7 at its pins" >&2; exit 1; }
  NEW=$(field $L/restart.json new_session) && [ -n "$NEW" ] || { echo "STOP: no new session in $L" >&2; exit 1; }
  H=$(python3 -I -c "import sys, time
print(time.strftime('%Y%m%d%H', time.gmtime(int(sys.argv[1].split('_')[0]))))" $NEW)
  [ -e $COV/coverage_dev_$H.json ] || { echo "pending: coverage_dev_$H.json is not written yet"; exit 5; }
  STATUS=$(python3 -I -c "import json, sys
print(((json.load(open(sys.argv[1])).get('sessions') or {}).get('session_' + sys.argv[2]) or {}).get('status'))" \
    $COV/coverage_dev_$H.json $NEW)
  printf '{"hour": "%s", "session": "%s", "status": "%s", "t": "%s"}\n' $H $NEW $STATUS "$(date -u +%FT%TZ)" \
    > $L/verify.json
  [ "$STATUS" = ok ] || { echo "FAULT: the new session's first coverage hour $H is $STATUS (see $L)" >&2; exit 2; }
  date -u +%FT%TZ > $L/done; echo "E0 done: the new main session $NEW's first coverage hour $H is ok"; exit 0
fi

if [ "${1:-}" = --recover ]; then
  [ -e $L/mutated ] && [ ! -e $L/restart_started ] && [ ! -e $L/restored.ok ] \
    || { echo "STOP: nothing to recover in $L (no change, a restart already ran, or already restored)" >&2; exit 1; }
  take_watch_lock || { echo "STOP: aux_mem_watch's lock not obtained; nothing changed" >&2; exit 1; }
  restore && { echo "recovered: rev6e's files are back (no restart)"; exit 0; }
  echo "RECOVERY INCOMPLETE: see $L" >&2; exit 1
fi

if [ "${1:-}" = --rollback ]; then
  take_watch_lock || { echo "STOP: aux_mem_watch's lock not obtained; nothing changed" >&2; exit 1; }
  # Under the lock, before anything is written (#181r3-R2): a gated transition, not rolled back, and EVERY earlier
  # attempt resolved as stopping nothing.  Each attempt keeps its own directory $RB/<n> for good; none is overwritten.
  [ -e $L/transition_pending ] && [ ! -e $L/rolled_back.ok ] \
    || { echo "STOP: no gated transition in $L to roll back, or it is rolled back already" >&2; exit 1; }
  attempts_nostop || { echo "STOP: an earlier rollback attempt in $RB is unresolved; nothing changed" >&2; exit 1; }
  at new && l_running || { echo "STOP: the package is not rev 7 at its pins, or L is not running" >&2; exit 1; }
  AUX=$(aux_session) || { echo "STOP: the aux is not observed in one session" >&2; exit 1; }
  lifecycle > $L/.rollback_lifecycle.tmp || { echo "STOP: the main's lifecycle could not be read; nothing changed" >&2
                                              exit 1; }
  mkdir -p $RB && n=$(( $(find $RB -mindepth 1 -maxdepth 1 -type d | wc -l) + 1 )) && A=$RB/$n && mkdir $A \
    && mv $L/.rollback_lifecycle.tmp $A/lifecycle_before && date -u +%FT%TZ > $A/started && sync $A/started $A \
    || { echo "STOP: the rollback attempt could not be recorded" >&2; exit 1; }
  nostop() {                            # the attempt stopped nothing: rev 7 back, then the attempt resolved
    if stop_issued $A/restart.json || [ "$(lifecycle)" != "$(cat $A/lifecycle_before)" ] \
        || ! systemctl is-active --quiet recorder_v4; then      # a stop is not ruled out: the files stay as they are
      echo "unresolved: a stop may have been issued or the main's lifecycle changed ($*)" > $A/unresolved
      return 1
    fi
    put new $P && imports new && at new && [ "$(lifecycle)" = "$(cat $A/lifecycle_before)" ] \
      && systemctl is-active --quiet recorder_v4 && { echo "$(date -u +%FT%TZ) $*" > $A/nostop; return 0; }
    echo "unresolved: rev 7 not verified back ($*)" > $A/unresolved
    return 1
  }
  if ! { put old $L && imports old; }; then
    nostop "the old files did not install" && echo "ROLLBACK STOPPED: the old files did not install; rev 7 is back" >&2
    exit 1
  fi
  python3 -I $SE --restart recorder_v4 --aux-session $AUX $PRE --report $A/restart.json > /dev/null; rc=$?
  if [ $rc = 0 ] && sources "$(field $A/restart.json new_session)" old; then
    date -u +%FT%TZ > $A/rolled_back; date -u +%FT%TZ > $L/rolled_back.ok
    echo "rolled back: the main runs rev6e again (attempt $n)"; exit 0
  fi
  if [ $rc != 0 ] && [ $rc != 2 ] && [ $rc != 4 ] && nostop "the rollback restart stopped nothing (exit $rc)"; then
    echo "ROLLBACK NOT RUN: nothing was stopped (exit $rc, see $A); rev 7 is back" >&2; exit 1
  fi
  [ -e $A/unresolved ] || echo "unresolved: exit $rc after a stop" > $A/unresolved
  [ $rc = 0 ] || [ $rc = 2 ] || [ $rc = 4 ] || recover_main      # the files stay as they are (rev6e)
  echo "ROLLBACK FAULT: attempt $n stopped the main and did not complete (exit $rc); it stays unresolved, so neither" \
       "--verify nor another --rollback runs; see $A" >&2
  exit 2
fi

# ---- the transition
if [ -e $L ]; then
  [ -e $L/restored.ok ] && [ ! -e $L/done ] || { echo "STOP: $L exists and is not a restored failed run" >&2; exit 1; }
  mv $L $L.failed_$(ts) || exit 1
fi
mkdir -p -m 700 $L || exit 1
stop() { echo "STOP: $*" >&2; echo "$*" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok; exit 1; }   # no change
at old || stop "the main's package is not rev6e at its pins"
for f in $FILES; do [ "$(sha $P/$f)" = "$(new $f)" ] || stop "$P/$f is not at its rev 7 pin"; done
[ "$(sha $P/SHA256SUMS)" = $P_SUMS ] || stop "$P/SHA256SUMS is not at its pin"
l_running || stop "L (stop_evidence.py at its pin, with its cron line and a recent lifecycle record) is not running"
systemctl is-active --quiet recorder_v4 && systemctl is-active --quiet recorder_v4_aux || stop "a recorder is not active"
sources $S2 old || stop "S2's manifest does not name the rev6e code"
AUX=$(aux_session) || stop "the aux is not observed in one session"
echo "$AUX" > $L/aux_session
take_watch_lock || stop "aux_mem_watch's lock not obtained within $LOCK_WAIT s"
lifecycle > $L/lifecycle_before || stop "the main's lifecycle could not be read"
die() {                                 # before the restart: the old files back, verified; never a restart
  echo "STOP: $*" >&2; echo "$*" >> $L/stopped.txt
  restore || echo "RESTORE INCOMPLETE: see $L" >&2
  [ -e $L/restored.ok ] && echo "the old files are back; nothing was restarted" >&2
  exit 1
}
trap 'die "interrupted by a signal"' INT TERM HUP
for f in $FILES SHA256SUMS; do
  cp -p $R/$f $L/$f.tmp && cmp -s $R/$f $L/$f.tmp && mv $L/$f.tmp $L/$f.before || die "backup of $f"
done
echo all > $L/mutated || die "the change record"
put new $P || die "installing the rev 7 files"
imports new || die "the rev 7 package does not import"
trap - INT TERM HUP                     # from here a signal must not restore: the restart may have begun
date -u +%FT%TZ > $L/restart_started
python3 -I $SE --restart recorder_v4 --waiver dev/$S2 --expect-session dev/$S2 --aux-session $AUX $PRE \
  --report $L/restart.json > /dev/null
rc=$?
unchanged() {                          # no stop issued (durable stages) AND the same live lifecycle as before
  ! stop_issued && [ "$(lifecycle)" = "$(cat $L/lifecycle_before)" ] && systemctl is-active --quiet recorder_v4
}
case $rc in
  0) NEW=$(field $L/restart.json new_session)
     sources "$NEW" new || { echo "the new session $NEW does not name the rev 7 code" >> $L/stopped.txt
                             echo "FAULT: the new session's code is not rev 7 (see $L)" >&2; exit 2; }
     python3 -I -c "import json, sys; o = json.load(open(sys.argv[1]))
sys.exit(0 if isinstance(o.get('new_observed_after_s'), (int, float)) and o['new_observed_after_s'] <= 300 else 1)" \
       $L/restart.json || { echo "the new session was not observed by session_boot within 5 min" >> $L/stopped.txt
                            echo "FAULT: the new session was not observed within 5 min (see $L)" >&2; exit 2; }
     date -u +%FT%TZ > $L/transition_pending
     echo "E0 restarted and gated: S2 (waived: rev6e stop), new main session $NEW on rev 7.  PENDING: run --verify" \
          "after its first coverage hour is written; records in $L"; exit 0;;
  3) if unchanged; then
       rm -f $L/restart_started
       restore && { echo "STOP: a precheck failed under the lock (see $L/restart.json); nothing was restarted; the" \
                         "old files are back" >&2; exit 1; }
       echo "RESTORE INCOMPLETE after a failed precheck: see $L" >&2; exit 1
     fi
     recover_main; echo "FAULT: exit 3 but the main's lifecycle changed; see $L" >&2; exit 1;;
  2) echo "FAULT: S2's stop failed G beyond the allowlist, or a systemctl step failed (see $L/restart.json); the main" \
          "runs rev 7" >&2; exit 2;;
  4) echo "FAULT: the new main session was not observed capturing within the wait (see $L/restart.json)" >&2; exit 4;;
  *) if unchanged; then
       rm -f $L/restart_started
       restore && { echo "STOP: stop_evidence.py failed before any stop (exit $rc); the old files are back" >&2; exit 1; }
       echo "RESTORE INCOMPLETE: see $L" >&2; exit 1
     fi
     recover_main
     echo "FAULT: stop_evidence.py exit $rc after a stop may have been issued; nothing restored; see $L" >&2; exit 1;;
esac
