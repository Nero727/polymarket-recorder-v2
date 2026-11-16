#!/bin/bash
# m5 (2026-11-16, operator request: add the Polymarket BTC Up/Down 5-minute markets): a second capture process for the
# 5-minute markets beside the unchanged main recorder.  Installs:
#   /home/ubuntu/rv4m5 (ubuntu, 755; files 644): recorder_v4_proposed.py (new: --spot/--no-spot and
#     --legacy-log/--no-legacy-log, both default on) and raw_capture.py, ref_meta_outcome.py, book_poller.py, which must
#     be byte-identical to the main recorder's copies in /home/ubuntu/rv4 (checked);
#   /etc/systemd/system/recorder_v4_m5.service (root, 644): --span-min 5 --raw-namespace m5 --no-spot
#     --no-binance-trades --no-legacy-log; no credentials file; MemoryMax 384M; CPUWeight 100 (main 1000);
#   /srv/rv4prod/raw/m5 (rv4capture, 755) and /var/lib/rv4_seal/m5 (ubuntu, 775);
#   /home/ubuntu/.config/gdrive/sync_rv4raw.sh (ubuntu, 755): NAMESPACES "dev second" -> "dev second m5", replaced
#     while holding the sync's own lock, so no upload runs meanwhile;
#   /home/ubuntu/rv4_quality/m5_windows.py (ubuntu, 644): the read-only window check, run on demand.
# Nothing of the main or aux recorder changes: /home/ubuntu/rv4/*, both unit files and their drop-ins are hashed before
# and after and must be identical, and both MainPIDs must be unchanged; otherwise everything is rolled back.
# Refuses before the latest declared soak's closure time unless --after-closure is given (the operator's go after the
# closure and R2 finalization).  --rollback: stop and disable the m5 unit, remove the unit file and /home/ubuntu/rv4m5,
# restore the sync script; the m5 data, its seals and m5_windows.py stay (nothing recorded is ever deleted).
# The workstation first copies the files below and this script into /home/ubuntu/rv4_m5_incoming/.
# Run as root: bash /home/ubuntu/rv4_m5_incoming/install_m5.sh --after-closure | --rollback
set -u -o pipefail
umask 022
I=${I:-/home/ubuntu/rv4_m5_incoming}
MAIN=${MAIN:-/home/ubuntu/rv4}; M5=${M5:-/home/ubuntu/rv4m5}
UNIT=${UNIT:-/etc/systemd/system/recorder_v4_m5.service}
RAW=${RAW:-/srv/rv4prod/raw/m5}; SEAL=${SEAL:-/var/lib/rv4_seal/m5}
SYNC=${SYNC:-/home/ubuntu/.config/gdrive/sync_rv4raw.sh}; SYNC_LOCK=${SYNC_LOCK:-/home/ubuntu/.config/gdrive/sync_rv4raw.lock}
Q=${Q:-/home/ubuntu/rv4_quality}; L=${L:-/home/ubuntu/rv4prod_records/install_m5}
SOAK=${SOAK:-/home/ubuntu/rv4prod_records/soak}
SYSTEMCTL=${SYSTEMCTL:-systemctl}; LOCK_WAIT=${LOCK_WAIT:-3600}
GUARDED="$MAIN/*.py /etc/systemd/system/recorder_v4.service /etc/systemd/system/recorder_v4_aux.service \
 /etc/systemd/system.control/recorder_v4.service.d/*.conf /etc/systemd/system.control/recorder_v4_aux.service.d/*.conf"
GUARDED=${GUARDED_OVERRIDE:-$GUARDED}
MODS="raw_capture.py ref_meta_outcome.py book_poller.py"
pin() { case $1 in
  recorder_v4_proposed.py) echo 879573c5b59706070de0cf911ed2e77d8039528d24239d9e3624e70d3205b3f5;;
  raw_capture.py) echo 94afcf9b4c7ae31955cc2c51e617add3323c9035ba642bf855c59f290bd7ba12;;
  ref_meta_outcome.py) echo 72b08394b764673dcf0366f8fa3865e78b3a03fa1eab2665301404a60234810c;;
  book_poller.py) echo 63bae580e56bff69e0768cc95919036ab4fc9aba3099a36b21f8ef509fac3e6a;;
  recorder_v4_m5.service) echo 0d4fd3b47303acf08f5e31b2f868c92981aff00c776c84adff21d8ee0cac7d36;;
  sync_rv4raw.sh) echo 1b01e9f42c66cc7591cc48b2d341498519a56cc42525e5ea52fa3dfd8c6bf428;;
  sync_rv4raw.sh.old) echo 1e90f4ebfbb55a3e9c1bfaa9feb04771e89b62947ee16f5cfe3c782d0c393266;;
  m5_windows.py) echo 36d229bb774a2f98571d9d2061184ba38c8250e2a68a5dbc7ce60dc894cffd9f;;
  esac; }
[ "$(id -u)" = 0 ] || [ -n "${HARNESS:-}" ] || { echo "STOP: run as root" >&2; exit 1; }
sha() { sha256sum "$1" | cut -c1-64; }
say() { echo "[$(date -u +'%F %T UTC')] $*" | tee -a "$L/log.txt"; }
die() { say "FAILED: $*"; exit 1; }
guard_state() {          # hashes of everything the install must not change, and the two recorders' MainPIDs
  for f in $GUARDED; do [ -e "$f" ] && echo "$(sha "$f") $f"; done
  echo "main_pid $($SYSTEMCTL show -p MainPID --value recorder_v4)"
  echo "aux_pid $($SYSTEMCTL show -p MainPID --value recorder_v4_aux)"
}
mkdir -p "$L" || { echo "STOP: cannot create $L" >&2; exit 1; }

rollback() {
  say "rollback: stopping and disabling recorder_v4_m5 (its data, seals and m5_windows.py stay)"
  $SYSTEMCTL disable --now recorder_v4_m5 >> "$L/log.txt" 2>&1
  rm -f "$UNIT"; $SYSTEMCTL daemon-reload
  rm -rf "$M5"
  if [ -f "$L/sync_rv4raw.sh.before" ]; then
    exec 7>>"$SYNC_LOCK" && flock -w "$LOCK_WAIT" 7 || die "the sync lock was not obtained; sync script NOT restored"
    install -o "$(stat -c %U "$SYNC")" -g "$(stat -c %G "$SYNC")" -m 755 "$L/sync_rv4raw.sh.before" "$SYNC"
    [ "$(sha "$SYNC")" = "$(pin sync_rv4raw.sh.old)" ] || die "the restored sync script does not match its old pin"
    flock -u 7
  fi
  [ ! -e "$UNIT" ] && [ ! -e "$M5" ] || die "rollback incomplete"
  say "rollback done"
}

if [ "${1:-}" = "--rollback" ]; then rollback; exit $?; fi
[ "${1:-}" = "--after-closure" ] || { echo "usage: install_m5.sh --after-closure | --rollback" >&2; exit 1; }

# ---- preconditions (nothing changed yet)
now=$(date +%s)
for d in "$SOAK"/soak_declaration_*.json; do
  [ -e "$d" ] || continue
  cf=$(python3 -I -c 'import json,sys; print(int(json.load(open(sys.argv[1]))["slots"]["closure_from"]))' "$d") \
    || die "cannot read the closure time of $d"
  [ "$now" -ge "$cf" ] || die "declared soak $(basename "$d") closes from $cf; now $now (nothing changed)"
done
for f in recorder_v4_proposed.py $MODS recorder_v4_m5.service sync_rv4raw.sh m5_windows.py; do
  [ "$(sha "$I/$f")" = "$(pin "$f")" ] || die "incoming $f does not match its pin (nothing changed)"
done
for f in $MODS; do
  [ "$(sha "$MAIN/$f")" = "$(pin "$f")" ] || die "the main recorder's $f differs from the pin; m5 would run other code"
done
[ "$(sha "$SYNC")" = "$(pin sync_rv4raw.sh.old)" ] || die "the installed sync script is not the expected old version"
[ ! -e "$UNIT" ] || die "$UNIT exists already (use --rollback first)"
$SYSTEMCTL is-active --quiet recorder_v4 || die "the main recorder is not active (nothing changed)"
guard_state > "$L/guard_before.txt" || die "guard state"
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

# ---- the sync script, under its own lock (no upload runs while it is replaced)
exec 7>>"$SYNC_LOCK"
flock -w "$LOCK_WAIT" 7
install -o "$(stat -c %U "$SYNC")" -g "$(stat -c %G "$SYNC")" -m 755 "$I/sync_rv4raw.sh" "$SYNC"
[ "$(sha "$SYNC")" = "$(pin sync_rv4raw.sh)" ]
flock -u 7

# ---- start, then prove the main and aux recorders untouched
$SYSTEMCTL daemon-reload
$SYSTEMCTL enable --now recorder_v4_m5
sleep "${START_WAIT:-20}"
$SYSTEMCTL is-active --quiet recorder_v4_m5
guard_state > "$L/guard_after.txt"
cmp -s "$L/guard_before.txt" "$L/guard_after.txt"
set +e; trap - ERR
$SYSTEMCTL show recorder_v4_m5 -p MainPID -p ActiveEnterTimestamp -p MemoryCurrent > "$L/m5_unit.txt"
say "installed: recorder_v4_m5 active; main and aux unchanged ($(wc -l < "$L/guard_after.txt") guarded items)"
