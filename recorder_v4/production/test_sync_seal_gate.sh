#!/bin/bash
# Offline harness for the seal gate of sync_rv4raw.sh (QMS #128 R2): the real script in a sandbox with a stub rclone
# (a local "Drive" directory) and the real rv4_seal.py.  A: the days are sealed before the cleanup and the sealed days'
# old chunk pairs are deleted; B: the seal upload fails -> the sync completes and no chunk is deleted.
# Run from recorder_v4/production:  bash test_sync_seal_gate.sh
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
fail=0
check() { if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; fail=1; fi; }
D1=$(date -u -d '2 days ago' +%Y%m%d); D2=$(date -u -d yesterday +%Y%m%d); D0=$(date -u +%Y%m%d)
setup() {
  SB=$(mktemp -d); export SB
  mkdir -p $SB/bin $SB/home/.config/gdrive $SB/lib $SB/raw/dev $SB/drive $SB/drive7 $SB/legacy $SB/seal
  cp $HERE/rv4_seal.py $HERE/pmb_stage3.py $HERE/pmb_ref.py $SB/lib/
  python - "$SB/raw/dev" "$D1" "$D2" "$D0" <<'PY'
import gzip, hashlib, json, os, sys, time
root, days = sys.argv[1], sys.argv[2:]
sd = os.path.join(root, "session_1_ab")
os.makedirs(sd)
o = 1
for day in days:
    for st in ("pm", "spot"):
        stem = f"{st}_1_ab_{day}12_001"
        raw = "".join(json.dumps({"v": "raw1", "s": "1_ab", "st": st, "o": o + i}) + "\n" for i in range(3)).encode()
        gz = gzip.compress(raw, mtime=0)
        open(os.path.join(sd, stem + ".jsonl.gz"), "wb").write(gz)
        json.dump({"stream": st, "hour": f"{day}12", "part": 1, "gz": stem + ".jsonl.gz", "gz_bytes": len(gz),
                   "gz_sha256": hashlib.sha256(gz).hexdigest(), "raw_sha256": hashlib.sha256(raw).hexdigest(),
                   "raw_lines": 3, "first_ordinal": o, "last_ordinal": o + 2, "status": "complete",
                   "part_kept": False}, open(os.path.join(sd, stem + ".manifest.json"), "w"))
        o += 3
old = time.time() - 3 * 3600
for n in os.listdir(sd):
    os.utime(os.path.join(sd, n), (old, old))
PY
  cat > $SB/bin/rclone <<'EOF'
#!/bin/bash
map() { local p="${1/drive:Recorder v4 raw/$SB/drive}"; echo "${p/drive:Task 7 GM Data/$SB/drive7}"; }
cmd=$1; shift; pos=(); ff=""; miss=""; dif=""
while [ $# -gt 0 ]; do case $1 in
  --files-from) ff=$2; shift 2;; --missing-on-dst) miss=$2; shift 2;; --differ) dif=$2; shift 2;;
  --transfers|--checkers|--stats) shift 2;; --*) shift;; *) pos+=("$1"); shift;; esac; done
case $cmd in
  md5sum) d=$(map "${pos[0]}"); mkdir -p "$d"; (cd "$d" && find . -type f | sed 's#^\./##' | sort | while read -r f; do echo "$(md5sum "$f" | cut -c1-32)  $f"; done);;
  copy) s=$(map "${pos[0]}"); d=$(map "${pos[1]}")
    case "$d" in */seal) [ -n "${FAIL_SEAL_UPLOAD:-}" ] && exit 1;; esac
    if [ -n "$ff" ]; then while read -r f; do [ -n "$f" ] || continue; mkdir -p "$(dirname "$d/$f")"; cp "$s/$f" "$d/$f"; done < "$ff"
    else mkdir -p "$d"; cp -r "$s"/. "$d"/; fi;;
  check) [ -n "$miss" ] && : > "$miss"; [ -n "$dif" ] && : > "$dif"; exit 0;;
  size) echo "Total size: 0";;
esac
EOF
  printf '#!/bin/bash\nargs=(); for a in "$@"; do [ "$a" = -n ] || args+=("$a"); done; exec "${args[@]}"\n' > $SB/bin/sudo
  printf '#!/bin/bash\n[ -n "${FAIL_LOCK:-}" ] && [ "$1" = -w ] && exit 1\nexit 0\n' > $SB/bin/flock   # -w: the compaction lock
  : > $SB/pmb.lock
  cat > $SB/bin/python3 <<'EOF'
#!/bin/bash
# Windows Python prints relative paths with backslashes and lines with CRLF; the box (Linux) prints / and LF
set -o pipefail
python "$@" | tr '\\' '/' | tr -d '\r'
EOF
  chmod +x $SB/bin/*
  sed -e "s#/home/ubuntu#$SB/home#g" -e "s#/srv/rv4prod/raw#$SB/raw#g" -e "s#/var/lib/rv4_seal#$SB/seal#g" \
      -e "s#/run/lock/rv4_pmb_ref.lock#$SB/pmb.lock#g" \
      -e "s#/usr/local/lib/rv4prod#$SB/lib#g" -e "s#/var/lib/polybot_recorder/raw_v4#$SB/legacy#g" \
      $HERE/sync_rv4raw.sh > $SB/sync.sh
}
run() { PATH=$SB/bin:$PATH NAMESPACES=dev RETAIN_MIN=60 bash $SB/sync.sh; echo $?; }
log() { cat $SB/home/.config/gdrive/sync_rv4raw.log; }
gz() { ls $SB/raw/dev/session_1_ab/ | grep -c "_$1.*jsonl.gz$"; }

echo "A: days sealed before the cleanup; sealed days' old pairs deleted"
setup
rc=$(run)
check "exit 0, DONE" '[ "$rc" = 0 ] && log | grep -q "sync DONE"'
check "seals written and uploaded for both past days, not today" '[ -f $SB/seal/dev/$D1.json ] && [ -f $SB/seal/dev/$D2.json ] && [ ! -e $SB/seal/dev/$D0.json ] && cmp -s $SB/seal/dev/$D1.json $SB/drive/dev/seal/$D1.json'
check "past days deleted locally (on Drive), today kept (no seal yet)" '[ "$(gz $D1)" = 0 ] && [ "$(gz $D2)" = 0 ] && [ "$(gz $D0)" = 2 ] && log | grep -q "KEEP (day $D0 has no seal on Drive)"'
check "the seal step ran before the cleanup" '[ "$(log | grep -n "seals:" | cut -d: -f1)" -lt "$(log | grep -n "DELETED" | head -1 | cut -d: -f1)" ]'
[ -n "${KEEP_SB:-}" ] || rm -rf $SB

echo "B: the seal upload fails -> the sync completes, nothing deleted"
setup
rc=$(FAIL_SEAL_UPLOAD=1 run)
check "exit 0, DONE, failure logged" '[ "$rc" = 0 ] && log | grep -q "sync DONE" && log | grep -q "SEAL FAILED"'
check "no chunk deleted" '[ "$(gz $D1)" = 2 ] && [ "$(gz $D2)" = 2 ] && ! log | grep -q "DELETED"'
[ -n "${KEEP_SB:-}" ] || rm -rf $SB

echo "C: the compaction lock is not obtained -> no seal written, the sync completes, nothing deleted"
setup
rc=$(FAIL_LOCK=1 run)
check "exit 0, DONE, failure logged, no seal" '[ "$rc" = 0 ] && log | grep -q "sync DONE" && log | grep -q "SEAL FAILED.*compaction lock" && [ -z "$(ls $SB/seal)" ]'
check "no chunk deleted" '[ "$(gz $D1)" = 2 ] && [ "$(gz $D2)" = 2 ] && ! log | grep -q "DELETED"'
[ -n "${KEEP_SB:-}" ] || rm -rf $SB

[ $fail = 0 ] && echo "ALL PASS" || { echo "FAILURES"; exit 1; }
