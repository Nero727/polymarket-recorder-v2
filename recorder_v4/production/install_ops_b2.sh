#!/bin/bash
# Operations batch 2 (QMS #151; DESIGN_QUALITY_OPS.md A10):
#   - session_boot.py (new; root, /usr/local/lib/rv4prod; /etc/cron.d/rv4-session-boot, every minute): the affirmative
#     session-to-boot evidence of DESIGN_RESEARCH_READY.md H1 (QMS #150r1 R2, approved at #150r2), records in
#     /var/lib/rv4_sessionboot and copies in the health folder.  Reads /proc and `systemctl show` only;
#   - health_upload.py (new) and coverage_hourly.sh (its health line calls it): the Drive copy of the health folder is
#     kept current, a grown append-only file replaced only when the Drive copy is a verified prefix.
# No recorder unit, package, limit or service change; rv4_7b is not touched.  Files pinned by sha256.
# Every change and any rollback run in one locked phase under coverage_hourly.sh's own lock (`flock $Q/.coverage.lock
# bash install_ops_b2.sh --locked`), so no hourly coverage or health upload runs while its files change.  The cron file
# is installed last and removed first.  Before the cron file, one run of session_boot.py must observe both recorder
# units with their sessions and copy its day file into the health folder.  Every change is backed up (validated) and
# recorded first; a failure undoes exactly the recorded changes (the state directory with the first run's records is
# moved into the run's records, not deleted).
# #151 R4: a session_boot run holds SBLOCK (outside the state directory) and never creates the state directory, which
# this installer creates.  A rollback removes the cron file, waits until 5 s past the next minute boundary (a run cron
# had already started has begun by then), then moves the state directory and the health copies while holding SBLOCK
# (a running invocation finishes first; a later one finds no state directory and writes nothing), and only then removes
# SBLOCK and the cron log, which did not exist before.  restored.ok is written after all of that.
# The workstation first copies the files into /home/ubuntu/rv4_ops_b2_incoming/.
# Run as: bash /home/ubuntu/rv4_ops_b2_incoming/install_ops_b2.sh
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_ops_b2_incoming; Q=/home/ubuntu/rv4_quality; LIB=/usr/local/lib/rv4prod
L=/home/ubuntu/rv4prod_records/install_ops_b2; SBD=/var/lib/rv4_sessionboot; CRONF=/etc/cron.d/rv4-session-boot
SBLOCK=/var/lib/rv4_sessionboot.lock; LOGF=/var/log/rv4_session_boot.log
OLD_COV=041be6cc1f50e6e213b615b19e464171d5e71d2172f699bf6bcecd21132a7e22
pin() { case $1 in
  session_boot.py) echo 4e0668f7ace91fb923ffd5c7dca01df3862daaf7c2fcd1d05005378477994dd4;;
  health_upload.py) echo a053c7aceb8a6dc6fa0013a214315cf35d07bd0d6477da3d2a2264fea88cae4a;;
  coverage_hourly.sh) echo 0a5a4d308f457fe9ebe692100fb664789baf316afc0b94d54e669192cfaebba6;;
  esac; }

restore() {                                                   # only in the locked phase
  local ok=1 n
  if [ -e $L/mutated ]; then
    for n in $(tac $L/mutated); do
      case $n in
        cron) sudo -n rm -f $CRONF || ok=0
              sleep $(( 65 - 10#$(date -u +%S) ));;                 # past the next minute boundary (#151 R4)
        statedir) sudo -n flock -w 120 $SBLOCK bash -c 'D=$1; R=$2; H=$3
                    [ ! -e $D ] || mv $D $R/sessionboot.added_by_run || exit 1
                    for f in $H/session_boot_*.jsonl; do [ ! -e $f ] || mv $f $R/ || exit 1; done' _ $SBD $L $Q/health \
                    && sudo -n rm -f $SBLOCK $LOGF || ok=0;;
        session_boot.py) sudo -n rm -f $LIB/session_boot.py || ok=0;;
        coverage_hourly.sh) cp -p $L/coverage_hourly.sh.before $Q/.coverage_hourly.sh.restore \
                              && mv -f $Q/.coverage_hourly.sh.restore $Q/coverage_hourly.sh || ok=0;;
        health_upload.py) [ ! -e $Q/health_upload.py ] || mv $Q/health_upload.py $L/health_upload.py.added_by_run || ok=0;;
        *) ok=0;;
      esac
    done
  fi
  [ $ok = 1 ] && date -u +%FT%TZ > $L/restored.ok
}
die() {
  echo "STOP: $*" >&2; echo "$*" >> $L/stopped.txt
  restore || true
  [ -e $L/restored.ok ] && echo "the recorded changes were undone under the lock; a rerun may follow" >&2 \
    || echo "RESTORE INCOMPLETE: see $L" >&2
  exit 1
}

if [ "${1:-}" = --locked ]; then
  # ------------------------------------------------------------------ the locked phase (coverage_hourly's lock held)
  [ "$(sha256sum $Q/coverage_hourly.sh | cut -c1-64)" = $OLD_COV ] \
    || { echo "STOP: coverage_hourly.sh changed (re-checked inside the lock); nothing changed" >&2
         echo "coverage_hourly.sh changed (inside the lock)" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok; exit 1; }
  trap 'die "interrupted by a signal"' INT TERM HUP
  trap '[ -e $L/done ] || [ -e $L/stopped.txt ] || die "unexpected exit"' EXIT
  echo health_upload.py >> $L/mutated || die "record of health_upload.py"
  install -m 644 $I/health_upload.py $Q/.health_upload.py.new && mv -f $Q/.health_upload.py.new $Q/health_upload.py \
    && cmp -s $I/health_upload.py $Q/health_upload.py || die "installing health_upload.py"
  cp -p $Q/coverage_hourly.sh $L/coverage_hourly.sh.tmp && cmp -s $Q/coverage_hourly.sh $L/coverage_hourly.sh.tmp \
    && mv $L/coverage_hourly.sh.tmp $L/coverage_hourly.sh.before || die "backup of coverage_hourly.sh"
  echo coverage_hourly.sh >> $L/mutated || die "record of coverage_hourly.sh"
  install -m 755 $I/coverage_hourly.sh $Q/.coverage_hourly.sh.new && mv -f $Q/.coverage_hourly.sh.new $Q/coverage_hourly.sh \
    && cmp -s $I/coverage_hourly.sh $Q/coverage_hourly.sh || die "installing coverage_hourly.sh"
  python3 -I -c "import sys; sys.path.insert(0, sys.argv[1]); import health_upload" $Q && bash -n $Q/coverage_hourly.sh \
    || die "the new upload does not import or the hourly script does not parse"
  echo session_boot.py >> $L/mutated || die "record of session_boot.py"
  sudo -n install -m 644 -o root -g root $I/session_boot.py $LIB/.session_boot.py.new \
    && sudo -n mv -f $LIB/.session_boot.py.new $LIB/session_boot.py && sudo -n cmp -s $I/session_boot.py $LIB/session_boot.py \
    || die "installing session_boot.py"
  echo statedir >> $L/mutated || die "record of the state directory"
  sudo -n install -d -m 755 -o root -g root $SBD || die "creating the state directory"
  sudo -n python3 -I $LIB/session_boot.py > $L/first_run.out 2>&1 || die "the first run failed: $(tail -1 $L/first_run.out)"
  python3 -I - $SBD $Q/health > $L/first_run.check 2>&1 <<'EOF' || die "the first run's record: $(tail -1 $L/first_run.check)"
import json, sys
from pathlib import Path
d, h = Path(sys.argv[1]), Path(sys.argv[2])
f = sorted(d.glob("session_boot_*.jsonl"))[-1]
rec = json.loads(f.read_text().splitlines()[-1])
u = rec["units"]
for k in ("recorder_v4", "recorder_v4_aux"):
    assert u[k]["status"] == "observed" and u[k]["sessions"], f"{k}: {u[k]}"
assert (h / f.name).read_bytes() == f.read_bytes(), "the health copy differs"
print(rec["boot_id"], "; ".join(f"{k} pid {v['pid']} {','.join(v['sessions'])}" for k, v in sorted(u.items())))
EOF
  echo cron >> $L/mutated || die "record of the cron file"
  sudo -n install -m 644 -o root -g root $L/cron.new $CRONF && sudo -n cmp -s $L/cron.new $CRONF || die "installing the cron file"
  date -u +%FT%TZ > $L/done
  exit 0
fi

# -------------------------------------------------------------------- checks (nothing changes here)
ts=$(date -u +%Y%m%dT%H%M%SZ)
if [ -e $L ]; then
  [ -e $L/restored.ok ] && [ ! -e $L/done ] || { echo "STOP: $L exists and is not a restored failed run" >&2; exit 1; }
  mv $L $L.failed_$ts || { echo "STOP: cannot move the failed run's records aside" >&2; exit 1; }
fi
mkdir -p -m 700 $L || exit 1
stop() { echo "STOP: $*" >&2; echo "$*" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok; exit 1; }   # nothing changed
for f in session_boot.py health_upload.py coverage_hourly.sh; do
  [ "$(sha256sum $I/$f | cut -c1-64)" = "$(pin $f)" ] || stop "$f is not the reviewed file"
  case $f in *.py) python3 -I -c "import ast, sys; ast.parse(open(sys.argv[1]).read())" $I/$f;; *) bash -n $I/$f;; esac \
    || stop "syntax of $f"
done
[ -e $L/../install_ops_b1/done ] || stop "operations batch 1 is not installed"
[ "$(sha256sum $Q/coverage_hourly.sh | cut -c1-64)" = $OLD_COV ] || stop "coverage_hourly.sh is not the expected version"
[ ! -e $Q/health_upload.py ] && [ ! -e $LIB/session_boot.py ] && [ ! -e $CRONF ] && [ ! -e $SBD ] \
  && [ ! -e $SBLOCK ] && [ ! -e $LOGF ] || stop "a file of this batch exists already"
[ -z "$(ls $Q/health/session_boot_*.jsonl 2>/dev/null)" ] || stop "session_boot records exist already in the health folder"
for u in recorder_v4 recorder_v4_aux; do
  [ "$(systemctl is-active $u.service)" = active ] || stop "$u is not active (both must run for the first observation)"
done
printf '%s\n' "# rv4: session-to-boot evidence (QMS #151; DESIGN_RESEARCH_READY.md H1)" \
  "* * * * * root /usr/bin/python3 -I /usr/local/lib/rv4prod/session_boot.py >> /var/log/rv4_session_boot.log 2>&1" \
  > $L/cron.new || stop "preparing the cron file"
SELF=$(readlink -f "$0")
flock -w 900 $Q/.coverage.lock bash "$SELF" --locked
rc=$?
if [ -e $L/done ]; then
  echo "operations batch 2 installed; first observation: $(tail -1 $L/first_run.check); records in $L"; exit 0
fi
[ -e $L/stopped.txt ] || { echo "STOP: the lock was not obtained (exit $rc); nothing changed" >&2
                           echo "lock not obtained" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok; }
exit 1
