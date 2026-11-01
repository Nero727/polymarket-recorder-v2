#!/bin/bash
# Disk space (QMS #178; DESIGN_DISK_SPACE.md D1-D3).  Under the label runner's lock ($Q/.eligibility.lock) AND the chain
# runner's lock ($Q/.pm_chain.lock):
#   - replaces eligibility.py, rv4_research.py and eligibility_run.sh in /home/ubuntu/rv4_quality (labels written as
#     .json.gz, both stored forms read, content identity; D1);
#   - adds convert_labels.py (the separate, later conversion; not run here), prune_rpc.py and prune_rpc.sh (D2) there,
#     and the ubuntu crontab line of prune_rpc.sh;
#   - adds /usr/local/lib/rv4prod/legacy_prune.py (root, D3) and /etc/cron.d/rv4-legacy-prune.
# No recorder or service change.  Pinned old and new files; every replaced file backed up and validated; on any failure
# the old files, the crontab and the absence of every new file are restored and verified (the install_b176.sh
# pattern).  The workstation first copies the six files and this script into /home/ubuntu/rv4_disk178_incoming/.
# Run as: bash /home/ubuntu/rv4_disk178_incoming/install_disk178.sh
set -u -o pipefail
umask 022
I=/home/ubuntu/rv4_disk178_incoming; Q=/home/ubuntu/rv4_quality; L=/home/ubuntu/rv4prod_records/install_disk178
RL=/usr/local/lib/rv4prod; CD=/etc/cron.d/rv4-legacy-prune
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
  rv4_research.py) echo f7d4da9779258d7cebd217e0c539534ac28d261079471afda7a8e9ac05edd1b5;;
  eligibility_run.sh) echo c1c0a170e9f9f4813427433267f69f3040cc527363d8f5f33b827d1c2ae9e510;;
  convert_labels.py) echo 6476a0bd4c0b37db5acf76f10d5f17024a136f729dab94f88d35ab6c8f67c512;;
  prune_rpc.py) echo e0dbc9354ccce0ec87d0a759d96086a83616376fd20c5ea86dabf96af11e6098;;
  prune_rpc.sh) echo 6485db4a324fd6350e8eab7c3988806078f13456aa158a016d373fdc3ce4fb81;;
  legacy_prune.py) echo 1b35687cb6d2a0218ad310c07fe6a5514cf80f3ec2ee5af30dd35e8e1b8da236;;
  esac; }

restore() {
  local ok=1 f
  if [ -e $L/mutated ]; then
    for f in $(tac $L/mutated); do
      case $f in
        crontab) crontab $L/crontab.before && crontab -l | cmp -s - $L/crontab.before || ok=0;;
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
  [ -e $L/restored.ok ] && echo "the old state is back; a rerun may follow" >&2 || echo "RESTORE INCOMPLETE: see $L" >&2
  exit 1
}
if [ "${1:-}" = --recover ]; then restore && exit 0; exit 1; fi
if [ "${1:-}" = --locked ]; then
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
  { crontab -l; echo "$CRON"; } | crontab - && crontab -l | grep -qxF "$CRON" || die "adding the crontab line"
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
SELF=$(readlink -f "$0")
flock -w 1800 $Q/.eligibility.lock flock -w 1800 $Q/.pm_chain.lock bash "$SELF" --locked
rc=$?
[ -e $L/done ] && { echo "QMS #178 D1-D3 installed; records in $L (the label conversion is a separate step)"; exit 0; }
if [ -e $L/mutated ] && [ ! -e $L/restored.ok ]; then
  echo "the locked phase ended after a change without a verified restore (exit $rc)" >> $L/stopped.txt
  flock -w 1800 $Q/.eligibility.lock flock -w 1800 $Q/.pm_chain.lock bash "$SELF" --recover
  [ -e $L/restored.ok ] || echo "RESTORE INCOMPLETE (or the lock was not obtained for it): see $L" >&2
  exit 1
fi
[ -e $L/stopped.txt ] && exit 1
echo "STOP: the locked phase did not run or changed nothing (exit $rc); nothing changed" >&2
echo "locked phase without a change (exit $rc)" >> $L/stopped.txt; date -u +%FT%TZ > $L/restored.ok
exit 1
