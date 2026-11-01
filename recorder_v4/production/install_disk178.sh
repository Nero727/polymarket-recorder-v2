#!/bin/bash
# Disk space (QMS #178; DESIGN_DISK_SPACE.md D1-D3, revision 2 after #178r1).  Under the label runner's lock
# ($Q/.eligibility.lock) AND the chain runner's lock ($Q/.pm_chain.lock):
#   - replaces eligibility.py, rv4_research.py and eligibility_run.sh in /home/ubuntu/rv4_quality (labels written as
#     .json.gz, both stored forms read, content identity; D1);
#   - adds convert_labels.py (the separate, later conversion; not run here), prune_rpc.py and prune_rpc.sh (D2) there,
#     and the ubuntu crontab line of prune_rpc.sh;
#   - adds /usr/local/lib/rv4prod/legacy_prune.py (root, D3) and /etc/cron.d/rv4-legacy-prune.
# No recorder or service change.  Pinned old and new files; every replaced file backed up and validated.
# Lock ownership (#178r1-2): THIS process opens both locks on descriptors 8 and 9 and holds them from before the first
# change until it exits; the worker (--locked) and the recovery (--recover) inherit them, so a killed worker never
# releases them and no producer runs between a failure and its restore.
# Restore (on any failure, --recover, --rollback): if the new producer was installed, every label version stored only
# as .gz first gets its plain .json, verified, by the pinned convert_labels.py on the inherited lock (--lock-fd 8, with
# a whole-expansion disk preflight and RESERVE_GB kept free).  If that is not possible, the restore is REFUSED and the
# new code, which reads both forms, stays.  Then the old files are put back and checked, every new file is removed,
# our crontab line removed (the crontab read in full first; a failed read or check changes nothing and gives no
# restored.ok; the result must equal the old crontab without our line, #178r2-2), the cron.d file removed.
# --rollback (#178r1-3): the one rollback entry point, before or after the bulk label conversion, under one lock owner.
# --recover: the same restore after a failed run, also after a lost lock (it materializes before restoring).
# The workstation first copies the seven files and this script into /home/ubuntu/rv4_disk178_incoming/.
# Run as: bash /home/ubuntu/rv4_disk178_incoming/install_disk178.sh [--rollback | --recover]
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_disk178_incoming; Q=/home/ubuntu/rv4_quality; L=/home/ubuntu/rv4prod_records/install_disk178
RL=/usr/local/lib/rv4prod; CD=/etc/cron.d/rv4-legacy-prune
LOCK_WAIT=${LOCK_WAIT:-1800}; RESERVE_GB=${RESERVE_GB:-7}
FILES="eligibility.py rv4_research.py eligibility_run.sh"           # replaced
ADDED="convert_labels.py prune_rpc.py prune_rpc.sh"                  # new in $Q
CRON='20 3 * * * /home/ubuntu/rv4_quality/prune_rpc.sh >> /home/ubuntu/rv4_quality/prune_rpc.log 2>&1'
CDLINE='0 3 * * * root nice -n 19 ionice -c3 /usr/bin/python3 -I /usr/local/lib/rv4prod/legacy_prune.py /var/lib/polybot_recorder/raw_v4 /var/lib/rv4_legacy_prune/ledger.jsonl >> /var/log/rv4_legacy_prune.log 2>&1'
old() { case $1 in
  eligibility.py) echo 8506da9d6af22b087a0420bbed8fc56a88e653fa8012c0b220efb3015806a02f;;
  rv4_research.py) echo 292772de7df5f9d2620bc8c55b8100468b7ba908ac7f5ac75c07499d076738d7;;
  eligibility_run.sh) echo ef709ad9725211f9f1333d803985aaadde5393ec97f7a2000d6fc5bfe5fe67b6;;
  esac; }
new() { case $1 in
  eligibility.py) echo 2822a05d466f1bda58639e53267758f5b814511fc02430a7523783189c1cff6d;;
  rv4_research.py) echo b13eef2d9f0f093e91c7162f9cd1b0f50018f30399398a624c91283f318f7019;;
  eligibility_run.sh) echo c1c0a170e9f9f4813427433267f69f3040cc527363d8f5f33b827d1c2ae9e510;;
  convert_labels.py) echo ab587e0f6b4dc9658e7d529249e9993cadf868ef5e6e9f95be3ea57eae053ed6;;
  prune_rpc.py) echo 657fff4225f92ae7e42dd0e9b6d3dc4e6f50eb2d40f2d85b230db41b9723719c;;
  prune_rpc.sh) echo 6485db4a324fd6350e8eab7c3988806078f13456aa158a016d373fdc3ce4fb81;;
  legacy_prune.py) echo d3ba2efcd84beefa492712f4dc44a1161634fe2deee30835e11924218edae3a1;;
  esac; }

take_locks() {          # fd 8: the label runner's lock, fd 9: the chain runner's lock; inherited ones are re-checked
  { : >&8; } 2>/dev/null || exec 8>>$Q/.eligibility.lock || return 1
  flock -w $LOCK_WAIT 8 || return 1
  { : >&9; } 2>/dev/null || exec 9>>$Q/.pm_chain.lock || return 1
  flock -w $LOCK_WAIT 9 || return 1
}
materialize() {         # every version stored only as .gz gets its verified plain .json (#178r1-2, -3, -4)
  local c="" x
  for x in $I/convert_labels.py $Q/convert_labels.py; do
    [ -f $x ] && [ "$(sha256sum $x | cut -c1-64)" = "$(new convert_labels.py)" ] && { c=$x; break; }
  done
  [ -n "$c" ] || { echo "no reviewed convert_labels.py to materialize the labels with" >> $L/stopped.txt; return 1; }
  [ -d $Q/labels ] || return 0
  ( ulimit -v 1048576; nice -n 19 ionice -c3 python3 -I $c $Q/labels $Q/label_convert/ledger.jsonl \
      $Q/.eligibility.lock --rollback --lock-fd 8 --reserve-gb $RESERVE_GB ) >> $L/materialize.txt 2>&1
}
cron_remove() {         # only our line goes; every other job stays (#178r2-2).  A failed read changes nothing.
  local cur want got r
  cur=$(crontab -l) || { echo "restore: the crontab could not be read; left unchanged" >> $L/stopped.txt; return 1; }
  want=$(printf '%s\n' "$cur" | grep -vxF -- "$CRON"); r=$?
  [ $r -le 1 ] || { echo "restore: filtering the crontab failed; left unchanged" >> $L/stopped.txt; return 1; }
  if [ "$want" != "$cur" ]; then
    printf '%s\n' "$want" | crontab - || { echo "restore: the crontab write failed" >> $L/stopped.txt; return 1; }
  fi
  got=$(crontab -l) || { echo "restore: the crontab could not be read back" >> $L/stopped.txt; return 1; }
  [ "$got" = "$want" ] || { echo "restore: the crontab is not the intended one" >> $L/stopped.txt; return 1; }
}
cron_add() {            # the whole crontab read first; the result must be exactly the old one plus our line
  local cur got
  cur=$(crontab -l) || return 1
  printf '%s\n%s\n' "$cur" "$CRON" | crontab - || return 1
  got=$(crontab -l) || return 1
  [ "$got" = "$cur"$'\n'"$CRON" ]
}
restore() {
  local ok=1 f
  if [ -e $L/mutated ]; then
    if grep -qx eligibility.py $L/mutated && ! materialize; then
      echo "RESTORE REFUSED: the labels stored only as .gz could not all be given a verified plain form; the new" \
           "code, which reads both forms, stays (see materialize.txt)" >> $L/stopped.txt
      return 1
    fi
    for f in $(tac $L/mutated); do
      case $f in
        crontab) cron_remove || ok=0;;
        cron.d) sudo -n rm -f $CD; [ ! -e $CD ] || ok=0;;
        legacy_prune.py) sudo -n rm -f $RL/legacy_prune.py; [ ! -e $RL/legacy_prune.py ] || ok=0;;
        added:*) rm -f $Q/${f#added:}; [ ! -e $Q/${f#added:} ] || ok=0;;
        *) cp -p $L/$f.before $Q/.$f.restore && mv -f $Q/.$f.restore $Q/$f \
             && [ "$(sha256sum $Q/$f | cut -c1-64)" = "$(old $f)" ] || ok=0;;
      esac
    done
  fi
  [ $ok = 1 ] && date -u +%FT%TZ > $L/restored.ok
}
die() {
  echo "STOP: $*" >&2; echo "$*" >> $L/stopped.txt
  restore || true
  [ -e $L/restored.ok ] && echo "the old state is back; a rerun may follow" >&2 \
    || echo "RESTORE INCOMPLETE OR REFUSED: see $L" >&2
  exit 1
}
if [ "${1:-}" = --recover ]; then
  take_locks || { echo "STOP: the locks were not obtained for the recovery; nothing changed" >&2; exit 1; }
  restore && exit 0
  exit 1
fi
if [ "${1:-}" = --rollback ]; then
  [ -e $L/done ] && [ ! -e $L/rolled_back.ok ] || { echo "STOP: no installed run in $L to roll back" >&2; exit 1; }
  take_locks || { echo "STOP: the locks were not obtained; nothing changed" >&2; exit 1; }
  date +%s%N > $L/rollback_locked_at
  rm -f $L/restored.ok
  if restore; then
    date -u +%FT%TZ > $L/rolled_back.ok
    echo "rolled back: every label version has its plain form; the old files are back"; exit 0
  fi
  echo "ROLLBACK INCOMPLETE OR REFUSED: see $L/stopped.txt" >&2; exit 1
fi
if [ "${1:-}" = --locked ]; then
  flock -n 8 && flock -n 9 || { echo "STOP: the worker does not hold the inherited locks" >&2
    echo "the worker did not hold the locks" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok; exit 1; }
  for f in $FILES; do
    if [ "$(sha256sum $Q/$f | cut -c1-64)" != "$(old $f)" ]; then
      echo "STOP: $f changed (re-checked inside the lock); nothing changed" >&2
      echo "$f changed (inside the lock)" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok; exit 1
    fi
  done
  trap 'die "interrupted by a signal"' INT TERM HUP
  trap '[ -e $L/done ] || [ -e $L/stopped.txt ] || die "unexpected exit"' EXIT
  for f in $FILES; do
    cp -p $Q/$f $L/$f.tmp && cmp -s $Q/$f $L/$f.tmp && mv $L/$f.tmp $L/$f.before || die "backup of $f"
    echo $f >> $L/mutated || die "record of $f"
    m=644; [ $f = eligibility_run.sh ] && m=755
    install -m $m $I/$f $Q/.$f.new && mv -f $Q/.$f.new $Q/$f && [ "$(sha256sum $Q/$f | cut -c1-64)" = "$(new $f)" ] \
      || die "installing $f"
  done
  for f in $ADDED; do
    echo added:$f >> $L/mutated || die "record of $f"
    m=644; [ $f = prune_rpc.sh ] && m=755
    install -m $m $I/$f $Q/.$f.new && mv -n $Q/.$f.new $Q/$f && [ ! -e $Q/.$f.new ] \
      && [ "$(sha256sum $Q/$f | cut -c1-64)" = "$(new $f)" ] || die "adding $f"
  done
  echo legacy_prune.py >> $L/mutated || die "record of legacy_prune.py"
  sudo -n install -m 755 -o root -g root $I/legacy_prune.py $RL/legacy_prune.py \
    && [ "$(sha256sum $RL/legacy_prune.py | cut -c1-64)" = "$(new legacy_prune.py)" ] || die "adding legacy_prune.py"
  ( cd /tmp && python3 -I -c "import sys; sys.path.insert(0, sys.argv[1]); import eligibility as E, rv4_research as R, convert_labels, prune_rpc
assert E.LABEL_RE.pattern == R.LABEL_RE.pattern and E.LABEL_RE.match('eligibility_2026110100_v2.json.gz')
assert callable(E.write_label) and callable(R.Label.digest)" $Q ) || die "the new files do not import"
  ( cd /tmp && python3 -I -c "import ast, sys; ast.parse(open(sys.argv[1]).read())" $RL/legacy_prune.py ) \
    || die "the installed legacy_prune.py does not parse"
  echo crontab >> $L/mutated || die "record of the crontab"
  cron_add || die "adding the crontab line"
  echo cron.d >> $L/mutated || die "record of $CD"
  printf '# rv4: daily discard of the closed old-format log files (QMS #178 D3)\n%s\n' "$CDLINE" > $L/cron.d.new \
    && sudo -n install -m 644 -o root -g root $L/cron.d.new $CD && sudo -n cmp -s $L/cron.d.new $CD || die "adding $CD"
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
for f in $FILES $ADDED legacy_prune.py; do
  [ "$(sha256sum $I/$f | cut -c1-64)" = "$(new $f)" ] || stop "$f is not the reviewed file"
  case $f in *.py) python3 -I -c "import ast, sys; ast.parse(open(sys.argv[1]).read())" $I/$f || stop "syntax of $f";;
             *.sh) bash -n $I/$f || stop "syntax of $f";; esac
done
for f in $FILES; do [ "$(sha256sum $Q/$f | cut -c1-64)" = "$(old $f)" ] || stop "the installed $f is not the expected version"; done
for f in $ADDED; do [ ! -e $Q/$f ] || stop "$Q/$f exists already"; done
[ ! -e $RL/legacy_prune.py ] && [ ! -e $CD ] || stop "legacy_prune is installed already"
crontab -l | grep -q prune_rpc && stop "a prune_rpc crontab line exists already"
crontab -l > $L/crontab.before || stop "cannot save the crontab"
take_locks || stop "the locks were not obtained within ${LOCK_WAIT} s; nothing changed"
date +%s%N > $L/locked_at                       # from here until this process exits, the locks are ours
SELF=$(readlink -f "$0")
bash "$SELF" --locked                           # inherits fds 8 and 9: a killed worker cannot release them
rc=$?
[ -e $L/done ] && { echo "QMS #178 D1-D3 installed; records in $L (the label conversion is a separate step)"; exit 0; }
if [ -e $L/mutated ] && [ ! -e $L/restored.ok ]; then
  echo "the locked phase ended after a change without a verified restore (exit $rc)" >> $L/stopped.txt
  bash "$SELF" --recover                        # still under this process's locks
  [ -e $L/restored.ok ] || echo "RESTORE INCOMPLETE OR REFUSED: see $L" >&2
  exit 1
fi
[ -e $L/stopped.txt ] && exit 1
echo "STOP: the locked phase did not run or changed nothing (exit $rc); nothing changed" >&2
echo "locked phase without a change (exit $rc)" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok
exit 1
