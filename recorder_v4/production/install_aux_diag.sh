#!/bin/bash
# Aux close-code diagnostics (QMS #149; #147 Q2 d): deploys the package change that records the status code and reason
# of the server's CLOSE frame (websocket-client 1.9.0 hands it to on_error) into the AUX recorder's package copy
# /home/ubuntu/rv4_7b only -- recorder_v4_proposed.py, test_recorder_v4.py and SHA256SUMS -- and restarts
# recorder_v4_aux once.  The main recorder (/home/ubuntu/rv4, the 2026-10-10 build) is not touched.
#   - pinned files; the copy must match its current manifest first (sha256sum -c);
#   - under the aux watch's lock (no watch run meanwhile): the pins, the installed manifest and the active unit are
#     checked AGAIN (#149 R1: the lock wait can take 10 min), then back up the three files (validated), replace them
#     atomically, verify the new manifest, restart the aux unit, and verify that capture resumed: a new session
#     directory in /srv/rv4prod/raw/second whose pmb and spot open chunks grow, the unit still active and the session
#     still the newest after that (#149 R2), within a waiting budget of 120 s;
#   - any failure restores the three files and restarts the aux unit again (verified the same way); the records say
#     whether the second restart resumed.
# The restart is a planned interruption of the backup stream and the aux Binance capture (a few seconds); the aux watch
# records it (as unplanned, with its gap) on its next run.
# The workstation first copies the three files and this script into /home/ubuntu/rv4_auxdiag_incoming/.
# Run as: bash /home/ubuntu/rv4_auxdiag_incoming/install_aux_diag.sh
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_auxdiag_incoming; P=/home/ubuntu/rv4_7b; L=/home/ubuntu/rv4prod_records/install_aux_diag
RAW2=/srv/rv4prod/raw/second; AUXLOCK=/var/lib/rv4_auxwatch/.lock; UNIT=recorder_v4_aux.service
FILES="recorder_v4_proposed.py test_recorder_v4.py SHA256SUMS"
OLD_MAN=98d791be66e8e0ba32b9beab4e1b8a4bc2b9c7b4d0905dd2c7cc7e01a8879bca
pin() { case $1 in
  recorder_v4_proposed.py) echo dd6d87260615e4fbbbd17fbe494001c5e53aa7b4f87ddd532ca806b05cba762b;;
  test_recorder_v4.py) echo 1e4c2c624d87e024a330bc5f945910e27d368c2f5e476cf9de3e1abcb0faa90c;;
  SHA256SUMS) echo 40d08117c02815ba0817358fb7c3a06ce99d711ec4fd00ed953f534563762b9a;;
  esac; }

newest() { ls -d $RAW2/session_* 2>/dev/null | sort | tail -1; }
grows() {                       # $1 = a session dir: its pmb and spot open chunks grow between two looks
  local a b
  a=$(for s in pmb spot; do stat -c %s $1/${s}_*.jsonl.part 2>/dev/null | tail -1; done | tr '\n' ' ')
  sleep 10
  b=$(for s in pmb spot; do stat -c %s $1/${s}_*.jsonl.part 2>/dev/null | tail -1; done | tr '\n' ' ')
  set -- $a; local a1=${1:-0} a2=${2:-0}; set -- $b; [ "${1:-0}" -gt "$a1" ] && [ "${2:-0}" -gt "$a2" ]
}
restart_verified() {            # restart the aux unit; true when a NEW session captures within 120 s of waiting
  local before s waited=0
  before=$(newest)
  sudo -n systemctl restart $UNIT || return 1
  while [ $waited -lt 120 ]; do
    s=$(newest)
    if [ "$s" != "$before" ] && [ "$(systemctl is-active $UNIT)" = active ]; then
      waited=$((waited + 10))                                   # grows() waits 10 s
      if grows "$s" && [ "$(systemctl is-active $UNIT)" = active ] && [ "$(newest)" = "$s" ]; then   # #149 R2
        echo "$s"; return 0
      fi
    fi
    sleep 2
    waited=$((waited + 2))
  done
  return 1
}
preflight() {                   # #149 R1: the evidence, checked before the lock and again inside it
  local f
  for f in $FILES; do [ "$(sha256sum $I/$f | cut -c1-64)" = "$(pin $f)" ] || { echo "$f is not the reviewed file"; return 1; }; done
  python3 -I -c "import ast, sys; ast.parse(open(sys.argv[1]).read())" $I/recorder_v4_proposed.py || { echo "syntax"; return 1; }
  [ "$(sha256sum $P/SHA256SUMS | cut -c1-64)" = "$OLD_MAN" ] && (cd $P && sha256sum -c --quiet SHA256SUMS) \
    || { echo "the aux package copy is not the expected stage-2 package"; return 1; }
  [ "$(systemctl is-active $UNIT)" = active ] || { echo "the aux unit is not active (start it first)"; return 1; }
}
restore() {
  local ok=1 n
  if [ -e $L/mutated ]; then
    for n in $(tac $L/mutated); do
      case $n in
        restart) ;;
        *) cp -p $L/$n.before $P/.$n.restore && mv -f $P/.$n.restore $P/$n || ok=0;;
      esac
    done
    if grep -qx restart $L/mutated; then
      if s=$(restart_verified); then echo "restored and restarted: $s" > $L/restart_after_restore
      else echo "the restart after the restore did NOT resume" > $L/restart_after_restore; ok=0; fi
    fi
  fi
  [ $ok = 1 ] && date -u +%FT%TZ > $L/restored.ok
}
die() {
  echo "STOP: $*" >&2; echo "$*" >> $L/stopped.txt
  restore || true
  [ -e $L/restored.ok ] && echo "the old package is back and the aux unit capturing; a rerun may follow" >&2 \
    || echo "RESTORE INCOMPLETE: see $L" >&2
  exit 1
}

if [ "${1:-}" = --locked ]; then                               # the aux watch's lock is held
  if ! why=$(preflight); then                                  # #149 R1: re-validated after the lock wait
    echo "STOP: $why (re-checked inside the lock); nothing changed" >&2
    echo "$why (inside the lock)" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok; exit 1
  fi
  trap 'die "interrupted by a signal"' INT TERM HUP
  trap '[ -e $L/done ] || [ -e $L/stopped.txt ] || die "unexpected exit"' EXIT
  for f in $FILES; do
    cp -p $P/$f $L/$f.tmp && cmp -s $P/$f $L/$f.tmp && mv $L/$f.tmp $L/$f.before || die "backup of $f"
    echo $f >> $L/mutated || die "record of $f"
    install -m 644 $I/$f $P/.$f.new && mv -f $P/.$f.new $P/$f && cmp -s $I/$f $P/$f || die "installing $f"
  done
  (cd $P && sha256sum -c --quiet SHA256SUMS) || die "the new package does not match its manifest"
  echo restart >> $L/mutated || die "record of the restart"
  s=$(restart_verified) || die "the aux unit did not resume capture within 120 s after the restart"
  echo "$s" > $L/new_session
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
why=$(preflight) || stop "$why"
SELF=$(readlink -f "$0")
sudo -n flock -w 600 $AUXLOCK sudo -n -u ubuntu bash "$SELF" --locked
rc=$?
if [ -e $L/done ]; then echo "aux close-code diagnostics installed; new session $(cat $L/new_session); records in $L"; exit 0; fi
[ -e $L/stopped.txt ] || { echo "STOP: the aux watch's lock was not obtained (exit $rc); nothing changed" >&2
                           echo "lock not obtained" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok; }
exit 1
