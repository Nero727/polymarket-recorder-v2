#!/bin/bash
# m5 (2026-11-16, operator request: add the Polymarket BTC Up/Down 5-minute markets; revised after QMS #194 R2, R3):
# a second capture process for the 5-minute markets beside the unchanged main recorder.  Installs:
#   /home/ubuntu/rv4m5 (ubuntu, 755; files 644): recorder_v4_proposed.py (new: --spot/--no-spot and
#     --legacy-log/--no-legacy-log, both default on) and raw_capture.py, ref_meta_outcome.py, book_poller.py, which must
#     be byte-identical to the main recorder's copies in /home/ubuntu/rv4 (checked);
#   /etc/systemd/system/recorder_v4_m5.service (root, 644): --span-min 5 --raw-namespace m5 --no-spot
#     --no-binance-trades --no-legacy-log; no credentials file; MemoryMax 384M; CPUWeight 100 (main 1000);
#   /srv/rv4prod/raw/m5 (rv4capture, 755) and /var/lib/rv4_seal/m5 (ubuntu, 775);
#   /home/ubuntu/.config/gdrive/sync_rv4raw.sh (owner kept, 755): NAMESPACES "dev second" -> "dev second m5",
#     replaced while holding the sync's own lock, so no upload runs meanwhile;
#   /home/ubuntu/rv4_quality/m5_windows.py (ubuntu, 644): the read-only window check, run on demand.
# GATE (QMS #194 R2): refuses unless the latest declared soak is certified: $SOAK/certificate_<t0>.json exists for the
# declaration with the highest t0, its identity equals that declaration's configuration.identity and its verdict
# starts with "certified"; every declaration's closure time has passed; no declaration at all is a refusal.  The
# certificate record is written only after the reviewer's certificate (closure, final upload and seals, R2
# finalization, E4, the committed and uploaded S6 report).
# GUARD (R3): the main and aux recorders' unit fragments and every effective drop-in (systemctl FragmentPath and
# DropInPaths), the main recorder's code (/home/ubuntu/rv4/*.py, SHA256SUMS) and both running MainPIDs are recorded
# before and after; an unreadable input or a process that is not running refuses the install.  A difference after
# the install is an INCIDENT: m5 is rolled back, the incident is recorded, and the main or aux change is NOT undone
# by this script (exit 2).
# --rollback: stop and disable the m5 unit and verify it stopped before removing its unit and code; restore the sync
# script; every step is checked, and a failure is reported as ROLLBACK INCOMPLETE.  The m5 data, its seals and
# m5_windows.py stay (nothing recorded is ever deleted).
# OPERATOR GO (2026-12-04, "You have the go"; main and aux stopped by the operator since 2026-11-27, the soak of
# 11-15 failed on the missed S4, so no certificate will exist): --operator-go skips the certificate gate and lets the
# guard accept a main or aux recorder that is known stopped (MainPID 0 and ActiveState inactive or failed); it must
# still be in the same state after the install, otherwise INCIDENT as above.  Everything else is the same.
# DISK GUARD (both modes): /usr/local/lib/rv4prod/m5_diskguard.py run every minute by /etc/cron.d/rv4-m5-diskguard
# stops m5 below 6 GB free (rv4prod-watch guards only main and aux); installed before m5 starts, removed by
# --rollback only after m5 is positively stopped.
# The workstation first copies the files below and this script into /home/ubuntu/rv4_m5_incoming/.
# Run as root: bash /home/ubuntu/rv4_m5_incoming/install_m5.sh --after-certificate | --operator-go | --rollback
set -u -o pipefail
umask 022
I=${I:-/home/ubuntu/rv4_m5_incoming}
MAIN=${MAIN:-/home/ubuntu/rv4}; M5=${M5:-/home/ubuntu/rv4m5}
UNIT=${UNIT:-/etc/systemd/system/recorder_v4_m5.service}
RAW=${RAW:-/srv/rv4prod/raw/m5}; SEAL=${SEAL:-/var/lib/rv4_seal/m5}
SYNC=${SYNC:-/home/ubuntu/.config/gdrive/sync_rv4raw.sh}; SYNC_LOCK=${SYNC_LOCK:-/home/ubuntu/.config/gdrive/sync_rv4raw.lock}
Q=${Q:-/home/ubuntu/rv4_quality}; L=${L:-/home/ubuntu/rv4prod_records/install_m5}
SOAK=${SOAK:-/home/ubuntu/rv4prod_records/soak}
GUARD_PY=${GUARD_PY:-/usr/local/lib/rv4prod/m5_diskguard.py}; GUARD_CRON=${GUARD_CRON:-/etc/cron.d/rv4-m5-diskguard}
SYSTEMCTL=${SYSTEMCTL:-systemctl}; LOCK_WAIT=${LOCK_WAIT:-3600}
MODE=${1:-}
MODS="raw_capture.py ref_meta_outcome.py book_poller.py"
pin() { case $1 in
  recorder_v4_proposed.py) echo 879573c5b59706070de0cf911ed2e77d8039528d24239d9e3624e70d3205b3f5;;
  raw_capture.py) echo 94afcf9b4c7ae31955cc2c51e617add3323c9035ba642bf855c59f290bd7ba12;;
  ref_meta_outcome.py) echo 72b08394b764673dcf0366f8fa3865e78b3a03fa1eab2665301404a60234810c;;
  book_poller.py) echo 63bae580e56bff69e0768cc95919036ab4fc9aba3099a36b21f8ef509fac3e6a;;
  recorder_v4_m5.service) echo 14257f06b62ee1a3e5e62765aca162a11c17c6b6bd7dc47621b7e977fde48e03;;
  m5_diskguard.py) echo fbd4f98da6bf721478bfda91666209abac7408946dc158e5166f1c0b7ab5e60c;;
  rv4-m5-diskguard) echo d40eaeabbe3225c2a435ce32a37b5b1da92c5012c5c2d47586c9100d41d38bef;;
  sync_rv4raw.sh) echo 1b01e9f42c66cc7591cc48b2d341498519a56cc42525e5ea52fa3dfd8c6bf428;;
  sync_rv4raw.sh.old) echo 1e90f4ebfbb55a3e9c1bfaa9feb04771e89b62947ee16f5cfe3c782d0c393266;;
  m5_windows.py) echo 380941360f3477408e42c4316f56bf8a44adc794d0435d059ce27e6c611b8459;;
  esac; }
[ "$(id -u)" = 0 ] || [ -n "${HARNESS:-}" ] || { echo "STOP: run as root" >&2; exit 1; }
sha() { sha256sum "$1" | cut -c1-64; }
hash_of() {              # a checked hash: non-zero unless sha256sum succeeded with a 64-hex digest (QMS #194r1)
  local h
  h=$(sha "$1") || return 1
  [[ "$h" =~ ^[0-9a-f]{64}$ ]] || return 1
  echo "$h"
}
say() { echo "[$(date -u +'%F %T UTC')] $*" | tee -a "$L/log.txt"; }
die() { say "FAILED: $*"; exit 1; }
guard_state() {          # stdout: the guarded state; non-zero (with a reason on stderr) when it cannot be read
  local u p f h frag dps st
  for u in recorder_v4 recorder_v4_aux; do
    p=$($SYSTEMCTL show -p MainPID --value "$u") || { echo "guard: systemctl show $u failed" >&2; return 1; }
    if [ "$MODE" = --operator-go ] && [ "$p" = 0 ]; then         # operator go: a known-stopped unit is accepted
      st=$($SYSTEMCTL show -p ActiveState --value "$u") || { echo "guard: ActiveState query of $u failed" >&2; return 1; }
      case "$st" in inactive|failed) ;; *) echo "guard: $u has MainPID 0 but ActiveState '$st'" >&2; return 1;; esac
      echo "pid $u 0 $st"
    else
      [[ "$p" =~ ^[1-9][0-9]*$ ]] || { echo "guard: $u is not running (MainPID '$p')" >&2; return 1; }
      echo "pid $u $p"
    fi
    frag=$($SYSTEMCTL show -p FragmentPath --value "$u") || { echo "guard: FragmentPath query of $u failed" >&2; return 1; }
    [ -n "$frag" ] || { echo "guard: $u has no unit fragment" >&2; return 1; }
    dps=$($SYSTEMCTL show -p DropInPaths --value "$u") || { echo "guard: DropInPaths query of $u failed" >&2; return 1; }
    for f in $frag $dps; do
      [ -r "$f" ] || { echo "guard: cannot read $f" >&2; return 1; }
      h=$(hash_of "$f") || { echo "guard: cannot hash $f" >&2; return 1; }
      echo "$h $u $f"
    done
  done
  for f in "$MAIN"/*.py "$MAIN"/SHA256SUMS; do
    [ -r "$f" ] || { echo "guard: cannot read $f" >&2; return 1; }
    h=$(hash_of "$f") || { echo "guard: cannot hash $f" >&2; return 1; }
    echo "$h $f"
  done
}
m5_stopped() {           # 0 only with positive evidence that recorder_v4_m5 runs no process (QMS #194r1)
  local load st pid
  load=$($SYSTEMCTL show -p LoadState --value recorder_v4_m5) || return 1
  st=$($SYSTEMCTL show -p ActiveState --value recorder_v4_m5) || return 1
  pid=$($SYSTEMCTL show -p MainPID --value recorder_v4_m5) || return 1
  [ "$pid" = 0 ] || return 1
  case "$st" in inactive|failed) ;; *) return 1;; esac
  case "$load" in loaded|not-found) return 0;; *) return 1;; esac      # not-found: the unit was never created
}
mkdir -p "$L" || { echo "STOP: cannot create $L" >&2; exit 1; }

rollback() {             # 0 = m5 removed and the sync script restored; 1 = ROLLBACK INCOMPLETE (reported)
  local ok=1 rc
  say "rollback: stopping and disabling recorder_v4_m5 (its data, seals and m5_windows.py stay)"
  if [ -e "$UNIT" ]; then
    $SYSTEMCTL disable --now recorder_v4_m5 >> "$L/log.txt" 2>&1; rc=$?
    [ $rc = 0 ] || say "rollback: disable --now recorder_v4_m5 failed (exit $rc)"
  fi
  if ! m5_stopped; then
    say "ROLLBACK INCOMPLETE: recorder_v4_m5 is not positively stopped (running, or its state or MainPID could not" \
        "be read); its unit and code are kept"
    return 1
  fi
  rm -f "$UNIT" || ok=0
  $SYSTEMCTL daemon-reload >> "$L/log.txt" 2>&1 || ok=0
  rm -rf "$M5" || ok=0
  rm -f "$GUARD_CRON" "$GUARD_PY" || ok=0                              # the disk guard goes only after m5 stopped
  [ ! -e "$UNIT" ] && [ ! -e "$M5" ] && [ ! -e "$GUARD_CRON" ] && [ ! -e "$GUARD_PY" ] || ok=0
  if [ -f "$L/sync_rv4raw.sh.before" ] && [ "$(sha "$SYNC")" != "$(pin sync_rv4raw.sh.old)" ]; then
    if exec 7>>"$SYNC_LOCK" && flock -w "$LOCK_WAIT" 7; then
      install -o "$(stat -c %U "$SYNC")" -g "$(stat -c %G "$SYNC")" -m 755 "$L/sync_rv4raw.sh.before" "$SYNC" || ok=0
      flock -u 7
    else
      say "rollback: the sync lock was not obtained; the sync script is not restored"; ok=0
    fi
  fi
  [ "$(sha "$SYNC")" = "$(pin sync_rv4raw.sh.old)" ] || ok=0
  if [ $ok = 1 ]; then
    say "rollback done: m5 unit, code and disk guard removed, sync script at its old pin (a rollback never touches" \
        "main or aux)"
    return 0
  fi
  say "ROLLBACK INCOMPLETE: unit present=$([ -e "$UNIT" ] && echo yes || echo no), code present=$([ -e "$M5" ] \
&& echo yes || echo no), disk guard present=$([ -e "$GUARD_CRON" ] || [ -e "$GUARD_PY" ] && echo yes || echo no), \
sync sha $(sha "$SYNC")"
  return 1
}

if [ "$MODE" = "--rollback" ]; then rollback; exit $?; fi
case "$MODE" in
  --after-certificate|--operator-go) ;;
  *) echo "usage: install_m5.sh --after-certificate | --operator-go | --rollback" >&2; exit 1;;
esac

# ---- the gate (nothing changed yet)
if [ "$MODE" = --operator-go ]; then
  echo "gate skipped on the operator's go (2026-12-04): no soak certificate required; main/aux may be known stopped" \
    > "$L/gate.txt"
else
python3 -I - "$SOAK" <<'PY' > "$L/gate.txt" 2>&1 || { cat "$L/gate.txt"; die "gate: $(tail -1 "$L/gate.txt") (nothing changed)"; }
import glob, json, os, sys, time
soak = sys.argv[1]
decls = []
for p in glob.glob(os.path.join(soak, "soak_declaration_*.json")):
    d = json.load(open(p))
    decls.append((int(d["t0"]), p, d))
if not decls:
    sys.exit("no soak declaration found")
for t0, p, d in decls:
    if time.time() < float(d["slots"]["closure_from"]):
        sys.exit(f"{os.path.basename(p)} closes from {d['slots']['closure_from']}")
t0, p, d = max(decls, key=lambda x: x[0])
ident = d["configuration"]["identity"]
cp = os.path.join(soak, f"certificate_{t0}.json")
if not os.path.exists(cp):
    sys.exit(f"no certificate record {os.path.basename(cp)} for the latest soak (identity {ident[:12]})")
c = json.load(open(cp))
if c.get("t0") != t0:                                                    # QMS #194r1: bound to this interval
    sys.exit(f"certificate t0 {c.get('t0')!r} is not the declaration's {t0}")
if c.get("identity") != ident:
    sys.exit(f"certificate identity {str(c.get('identity'))[:12]} is not the declaration's {ident[:12]}")
if not str(c.get("verdict", "")).startswith("certified"):
    sys.exit(f"certificate verdict {c.get('verdict')!r} does not start with 'certified'")
print(f"gate ok: soak T0 {t0}, identity {ident[:12]}, {c.get('verdict')} ({c.get('certificate')})")
PY
fi
say "$(tail -1 "$L/gate.txt")"
for f in recorder_v4_proposed.py $MODS recorder_v4_m5.service sync_rv4raw.sh m5_windows.py m5_diskguard.py \
         rv4-m5-diskguard; do
  [ "$(sha "$I/$f")" = "$(pin "$f")" ] || die "incoming $f does not match its pin (nothing changed)"
done
for f in $MODS; do
  [ "$(sha "$MAIN/$f")" = "$(pin "$f")" ] || die "the main recorder's $f differs from the pin; m5 would run other code"
done
[ ! -e "$UNIT" ] || die "$UNIT exists already (use --rollback first)"      # before the sync check: the clearer reason
[ ! -e "$GUARD_CRON" ] && [ ! -e "$GUARD_PY" ] || die "the m5 disk guard exists already (use --rollback first)"
[ "$(sha "$SYNC")" = "$(pin sync_rv4raw.sh.old)" ] || die "the installed sync script is not the expected old version"
guard_state > "$L/guard_before.txt" 2> "$L/guard_before.err" || die "$(cat "$L/guard_before.err") (nothing changed)"
cp -p "$SYNC" "$L/sync_rv4raw.sh.before" || die "backing up the sync script"
say "preconditions ok; installing"
trap 'set +e; trap - ERR; say "error: rolling back"; rollback; exit 1' ERR
set -e

# ---- code, unit, directories
install -d -o ubuntu -g ubuntu -m 755 "$M5"
for f in recorder_v4_proposed.py $MODS; do install -o ubuntu -g ubuntu -m 644 "$I/$f" "$M5/$f"; done
for f in recorder_v4_proposed.py $MODS; do [ "$(sha "$M5/$f")" = "$(pin "$f")" ]; done
install -d -o rv4capture -g rv4capture -m 755 "$RAW"
install -d -o ubuntu -g ubuntu -m 775 "$SEAL"
install -o ubuntu -g ubuntu -m 644 "$I/m5_windows.py" "$Q/m5_windows.py"
install -o root -g root -m 644 "$I/recorder_v4_m5.service" "$UNIT"
[ "$(sha "$UNIT")" = "$(pin recorder_v4_m5.service)" ]
install -o root -g root -m 644 "$I/m5_diskguard.py" "$GUARD_PY"           # the guard is in place before m5 starts
[ "$(sha "$GUARD_PY")" = "$(pin m5_diskguard.py)" ]
install -o root -g root -m 644 "$I/rv4-m5-diskguard" "$GUARD_CRON"
[ "$(sha "$GUARD_CRON")" = "$(pin rv4-m5-diskguard)" ]

# ---- the sync script, under its own lock (no upload runs while it is replaced)
exec 7>>"$SYNC_LOCK"
flock -w "$LOCK_WAIT" 7
install -o "$(stat -c %U "$SYNC")" -g "$(stat -c %G "$SYNC")" -m 755 "$I/sync_rv4raw.sh" "$SYNC"
[ "$(sha "$SYNC")" = "$(pin sync_rv4raw.sh)" ]
flock -u 7

# ---- start
$SYSTEMCTL daemon-reload
$SYSTEMCTL enable --now recorder_v4_m5
sleep "${START_WAIT:-20}"
$SYSTEMCTL is-active --quiet recorder_v4_m5
set +e; trap - ERR

# ---- prove the main and aux recorders untouched; a difference is an incident, not something this script can undo
if ! guard_state > "$L/guard_after.txt" 2> "$L/guard_after.err" || ! cmp -s "$L/guard_before.txt" "$L/guard_after.txt"; then
  say "INCIDENT: the main or aux recorder's state differs from before the install (or could not be read):"
  diff "$L/guard_before.txt" "$L/guard_after.txt" | tee -a "$L/log.txt"; cat "$L/guard_after.err" | tee -a "$L/log.txt"
  say "INCIDENT: removing m5 now; the main/aux difference is NOT undone by this script and must be investigated"
  rollback
  exit 2
fi
$SYSTEMCTL show recorder_v4_m5 -p MainPID -p ActiveEnterTimestamp -p MemoryCurrent > "$L/m5_unit.txt"
say "installed: recorder_v4_m5 active; main and aux unchanged ($(wc -l < "$L/guard_after.txt") guarded items)"
