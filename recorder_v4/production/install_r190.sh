#!/bin/bash
# QMS #190 (the #189 ruling: the T0 2026-11-09 soak failed; prospective three-use scope, the issue-bound restart waiver,
# and the operator's label rule r3 of 2026-11-15), replaces:
#   /usr/local/lib/rv4prod (root, 644):
#     soak_check.py    the restart waiver's lower bound is the issue record I (E3 stop_issued / aux intent_t; none: no
#                      waiver), never the journal's Stopping time; union obligations only for a declaration that
#                      declares them (before #190); soak_report.py and soak_e4_reader.py named as quality tools;
#     soak_declare.py  USES without trades_tape_union; certified_scope; old_attempt_before_issue; no union criteria;
#                      the E4 restore inside the interval; pins of the #190 files; the union_retired start condition;
#   /home/ubuntu/rv4_quality (ubuntu, 644):
#     eligibility.py   rule r3: a MISSING main chain check with certain misses <= 1% of the core groups passes as
#                      checked_misses_within_1pct_main (counts and ratio recorded); an older rule's label of an hour
#                      from RELABEL_FROM (2026110900) on is superseded under r3 by the label runner;
#     rv4_research.py  reads r2 and r3 labels; the within-1% statement checked (within_ok); per-item chain detail in
#                      the disclosure; in_certified_scope in the manifest;
#     service_check.py a union last-run status `retired` is not warned as stale.
# Then the union producer is retired: its line is removed from the ubuntu crontab (the other lines byte-identical)
# and $Q/union/.status/last_run.json is replaced by a final status {"outcome": "retired"}.  The failed soak's day
# files (rv4prod_records/soak/checks_1794182400) are copied into the records first.  No recorder, unit or other
# schedule change.  THIS process holds fd 9 = $Q/.eligibility.lock (the label runner) and fd 8 =
# $Q/.union_windows.lock (the union runner) from before the first change until it exits; pinned old and new files,
# every replaced file, the crontab and the union status backed up and verified; on any failure everything is restored
# and verified.  --rollback restores all of it under the same locks, except that the new rv4_research.py stays when a
# label was written since the install (labels of rule r3 stay; the old reader refuses them, the new one reads r2 and
# r3; the old producer never supersedes them, so the r3 hours keep the r3 rule).
# The workstation first copies the five files and this script into /home/ubuntu/rv4_r190_incoming/.
# Run as root: bash /home/ubuntu/rv4_r190_incoming/install_r190.sh [--rollback | --recover]
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_r190_incoming; Q=/home/ubuntu/rv4_quality; RL=/usr/local/lib/rv4prod
L=/home/ubuntu/rv4prod_records/install_r190; SOAK=/home/ubuntu/rv4prod_records/soak
LOCK_WAIT=${LOCK_WAIT:-3600}
FILES="soak_check.py soak_declare.py eligibility.py rv4_research.py service_check.py"
UNION_LINE='27,57 * * * * /home/ubuntu/rv4_quality/union_windows_hourly.sh >> /home/ubuntu/rv4_quality/union_windows_hourly.log 2>&1'
US=$Q/union/.status/last_run.json
dir() { case $1 in soak_*) echo $RL;; *) echo $Q;; esac; }
own() { case $1 in soak_*) echo root;; *) echo ubuntu;; esac; }
old() { case $1 in
  soak_check.py) echo 5b14d4197f8e2eb0cfec03c0784e209a0543ba37acb5cbd58748176c14b77818;;
  soak_declare.py) echo 0a90a959fba6fca1c274d1826d2627c9b2333866e3af0575603e6747d9eb9538;;
  eligibility.py) echo 2822a05d466f1bda58639e53267758f5b814511fc02430a7523783189c1cff6d;;
  rv4_research.py) echo 8165316387a2837b2f857e89bf53f8e5f38f086a6e1d02cf6f957c82b0b9388d;;
  service_check.py) echo b5181d1cbf3e64ee47274a52295cd39004f57cc5b08aca66526c57586933d635;;
  esac; }
new() { case $1 in
  soak_check.py) echo 0b71095837a20b329526a7a3738ccbe477feef8f1905affec6c1d0c0ed182985;;
  soak_declare.py) echo 484c6c64ce02d9774687fab895d85ed5568a5d3ffacba44fc0682c22ca0e0b66;;
  eligibility.py) echo 92aee5b20cbcdd37713f0b7e3400867c29ee7d61e4e06b4e2b75c2d4b7356977;;
  rv4_research.py) echo 62902e839ae017f3d686d90a1dc68ce34866ddd0be00dc3018d216787aa4d935;;
  service_check.py) echo 8031974b30a8069097d496e10d0fad35c27dc864474a4af8dbe0165ea1a21ec3;;
  esac; }
[ "$(id -u)" = 0 ] || { echo "STOP: run as root" >&2; exit 1; }
sha() { sha256sum "$1" | cut -c1-64; }
tab() { crontab -u ubuntu -l; }

take_lock() {           # fd 9 and fd 8 (see above); inherited ones are re-checked
  { : >&9; } 2>/dev/null || exec 9>>$Q/.eligibility.lock || return 1
  flock -w $LOCK_WAIT 9 || return 1
  { : >&8; } 2>/dev/null || exec 8>>$Q/.union_windows.lock || return 1
  flock -w $LOCK_WAIT 8 || return 1
}
restore() {
  local ok=1 f d
  if [ -e $L/mutated ]; then
    for f in $(tac $L/mutated); do
      case $f in
        crontab) crontab -u ubuntu $L/crontab.before && [ "$(tab | sha256sum | cut -c1-64)" = "$(sha $L/crontab.before)" ] \
                   || ok=0;;
        union_status) cp -p $L/union_last_run.before $Q/union/.status/.last_run.restore \
                        && mv -f $Q/union/.status/.last_run.restore $US && cmp -s $US $L/union_last_run.before || ok=0;;
        rv4_research.py) if [ -n "${KEEP_READER:-}" ]; then        # the new reader reads r2 and r3 labels
                           echo "rv4_research.py kept: r3 labels exist" >> $L/rollback_kept.txt
                         else
                           cp -p $L/$f.before $Q/.$f.restore && mv -f $Q/.$f.restore $Q/$f \
                             && [ "$(sha $Q/$f)" = "$(old $f)" ] || ok=0
                         fi;;
        *) d=$(dir $f)
           cp -p $L/$f.before $d/.$f.restore && mv -f $d/.$f.restore $d/$f && [ "$(sha $d/$f)" = "$(old $f)" ] || ok=0;;
      esac
    done
  fi
  [ $ok = 1 ] && date -u +%FT%TZ > $L/restored.ok
}
die() {
  echo "STOP: $*" >&2; echo "$*" >> $L/stopped.txt
  restore || true
  [ -e $L/restored.ok ] && echo "the old state is back; a rerun may follow" >&2 || echo "RESTORE INCOMPLETE: see $L" >&2
  exit 1
}
if [ "${1:-}" = --recover ]; then
  take_lock || { echo "STOP: the locks were not obtained for the recovery; nothing changed" >&2; exit 1; }
  restore && exit 0
  exit 1
fi
if [ "${1:-}" = --rollback ]; then
  [ -e $L/done ] && [ ! -e $L/rolled_back.ok ] || { echo "STOP: no installed run in $L to roll back" >&2; exit 1; }
  take_lock || { echo "STOP: the locks were not obtained; nothing changed" >&2; exit 1; }
  date +%s%N > $L/rollback_locked_at
  rm -f $L/restored.ok
  # a label written since the install is of rule r3, which the old reader refuses (no fallback to an older version):
  # then the new reader, which reads r2 and r3, stays
  [ -n "$(find $Q/labels -maxdepth 1 -name 'eligibility_*' -newer $L/done -print -quit)" ] && export KEEP_READER=1
  restore && { date -u +%FT%TZ > $L/rolled_back.ok; echo "rolled back: the old state is back"; exit 0; }
  echo "ROLLBACK INCOMPLETE: see $L" >&2; exit 1
fi
if [ "${1:-}" = --locked ]; then
  flock -n 9 && flock -n 8 || { echo "STOP: the worker does not hold the inherited locks" >&2
    echo "the worker did not hold the locks" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok; exit 1; }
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
    install -m 644 -o $(own $f) -g $(own $f) $I/$f $d/.$f.new && mv -f $d/.$f.new $d/$f \
      && [ "$(sha $d/$f)" = "$(new $f)" ] || die "installing $f"
  done
  # the union producer: its crontab line, then its final status (the union lock is ours: no run is in progress)
  tab > $L/crontab.before && [ -s $L/crontab.before ] || die "reading the ubuntu crontab"
  [ "$(grep -cxF "$UNION_LINE" $L/crontab.before)" = 1 ] || die "the union line is not in the crontab exactly once"
  grep -vxF "$UNION_LINE" $L/crontab.before > $L/crontab.new
  [ $(( $(wc -l < $L/crontab.before) - $(wc -l < $L/crontab.new) )) = 1 ] || die "the new crontab differs by more than the line"
  echo crontab >> $L/mutated || die "record of the crontab"
  crontab -u ubuntu $L/crontab.new && [ "$(tab | sha256sum | cut -c1-64)" = "$(sha $L/crontab.new)" ] \
    || die "installing the crontab"
  cp -p $US $L/union_last_run.before && cmp -s $US $L/union_last_run.before || die "backup of the union status"
  echo union_status >> $L/mutated || die "record of the union status"
  printf '{"tool": "install_r190.sh", "at_utc": "%s", "outcome": "retired", "detail": "QMS #189 Q2 / #190: union_windows_hourly.sh removed from the ubuntu crontab; trades_tape_union is outside the certified scope"}\n' \
    "$(date -u +%FT%TZ)" > $Q/union/.status/.last_run.r190 && chown ubuntu:ubuntu $Q/union/.status/.last_run.r190 \
    && sync $Q/union/.status/.last_run.r190 && mv -f $Q/union/.status/.last_run.r190 $US && sync $US \
    || die "writing the retired status"
  ( cd /tmp && /usr/bin/python3 -I -c "import sys; sys.path[:0] = [sys.argv[1], sys.argv[2]]
import soak_check as C, soak_declare as SD, eligibility as E, rv4_research as R, service_check as S
assert E.RULE == 'r3' and E.RELABEL_FROM == '2026110900' and E.MAIN_MISS_MAX_PCT == 1
assert R.RULES_READ == ('r2', 'r3') and callable(R.within_ok) and 'trades_tape_union' not in R.CERTIFIED_USES
assert list(SD.USES) == ['book_m', 'trades_tape_main', 'binance_trades']
assert 'union_by_s_after_session_close' not in SD.CRITERIA['f3']
assert C.QUALITY_ITEMS.match('code:rv4prod/soak_report.py') and callable(C.waiver_ws)
assert callable(S.pipeline)" $RL $Q ) || die "the new Python files do not import"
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
  /usr/bin/python3 -I -c "import ast, sys; ast.parse(open(sys.argv[1]).read())" $I/$f || stop "syntax of $f"
  [ "$(sha $(dir $f)/$f)" = "$(old $f)" ] || stop "the installed $f is not the expected version"
done
[ "$(tab | grep -cxF "$UNION_LINE")" = 1 ] || stop "the union line is not in the ubuntu crontab exactly once"
[ -s $US ] || stop "no union status file"
tar -C $SOAK -cf $L/failed_soak_1794182400_checks.tar checks_1794182400 soak_declaration_1794182400.json \
  || stop "copying the failed soak's day files"
take_lock || stop "the locks were not obtained within ${LOCK_WAIT} s; nothing changed"
date +%s%N > $L/locked_at                       # from here until this process exits, the locks are ours
SELF=$(readlink -f "$0")
bash "$SELF" --locked                           # inherits fd 9 and 8: a killed worker cannot release them
rc=$?
if [ -e $L/done ]; then
  echo "QMS #190 installed; records in $L"; exit 0
fi
if [ -e $L/mutated ] && [ ! -e $L/restored.ok ]; then
  echo "the locked phase ended after a change without a verified restore (exit $rc)" >> $L/stopped.txt
  bash "$SELF" --recover                        # still under this process's locks
  [ -e $L/restored.ok ] || echo "RESTORE INCOMPLETE: see $L" >&2
  exit 1
fi
[ -e $L/stopped.txt ] && exit 1
echo "STOP: the locked phase did not run or changed nothing (exit $rc); nothing changed" >&2
echo "locked phase without a change (exit $rc)" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok
exit 1
