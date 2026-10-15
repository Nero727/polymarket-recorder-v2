"""rv4prod-watch: one health line per run (a systemd timer runs it every 60 s as root) plus a disk guard.

Records what QMS #105 Q3 asks for during natural capture: the unit's state and restarts, cgroup memory.current /
memory.peak / memory.events / memory.stat (anon, file) / memory.pressure, CPU usage, free disk and the chrony tracking
line.  Read-only, except the disk guard: if free space on / falls below MIN_FREE_B and recorder_v4 is not known to be
stopped (including when the state query fails), it stops the unit cleanly (systemctl stop; Restart=always does not
restart an explicit stop) so the root filesystem never fills.
Rev 7: the same line also records the second capture process (recorder_v4_aux) under "aux", and a second, higher
disk guard stops ONLY the aux process below AUX_MIN_FREE_B, so the main recorder keeps its reserve (QMS #117r1 S1-R2).
QMS #118 R6: the main guard runs first and never waits for the aux process; the aux stop is queued with --no-block
(systemd finishes it within the aux unit's TimeoutStopSec = 180 s); an aux state query that fails counts as running;
free space is read again after any stop and recorded.
Headroom: the guard runs every 60 s and an aux stop takes at most 180 s, so aux can write for at most 240 s after free
space crosses AUX_MIN_FREE_B.  All spot streams of the main recorder together wrote 216 MB uncompressed in 23 min on
2026-10-15 (0.16 MB/s); even at 1 MB/s for aux plus 1 MB/s for main and one open chunk (< 300 MB) being compressed,
that is below 1 GB; the stage 2 backup adds the Polymarket rate once more (0.6 MB/s average, 1.8 MB/s peak raw on
2026-10-15), about 0.45 GB more in 240 s at peak, while the gap to the main guard is 4.5 GB.  The main recorder still captures Binance trades and Polymarket itself, so an aux stop loses no
data; the hourly continuity check reports the missing aux hours.
Rev 7 stage 2 (QMS #120): the aux guard is 6 GB, and "aux" records pmb_local_bytes, the bytes of the backup stream
(pmb_* chunks and their reference pairs) held in namespace "second", which stage 2 never uploads or deletes.
It never deletes anything.  Output: /var/lib/rv4prod_health/health_YYYYMMDD.jsonl (UTC day), root-only."""
import json, os, shutil, subprocess, time

UNIT = "recorder_v4.service"
CG = "/sys/fs/cgroup/system.slice/" + UNIT
OUT = "/var/lib/rv4prod_health"
MIN_FREE_B = 1_500_000_000
AUX_UNIT = "recorder_v4_aux.service"                         # rev 7
AUX_CG = "/sys/fs/cgroup/system.slice/" + AUX_UNIT
AUX_MIN_FREE_B = 6_000_000_000                               # rev 7 stage 2 (QMS #120)
AUX_RAW = "/srv/rv4prod/raw/second"
STOPPED = ("inactive", "failed")


def read(name, cg=CG):
    try:
        with open(os.path.join(cg, name)) as f:
            return f.read().strip()
    except OSError:
        return None


def kv(text, keys=None):
    out = {}
    for line in (text or "").splitlines():
        parts = line.split()
        if len(parts) == 2 and (keys is None or parts[0] in keys):
            out[parts[0]] = int(parts[1])
    return out


def run(cmd):
    try:
        return subprocess.run(cmd, capture_output=True, text=True, timeout=10).stdout.strip()
    except Exception as e:                                   # noqa: BLE001 - recorded, never fatal
        return f"error:{type(e).__name__}"


def show(unit, *keys):
    args = ["systemctl", "show", unit]
    for k in keys:
        args += ["-p", k]
    return dict(line.split("=", 1) for line in run(args).splitlines() if "=" in line)


def stop(unit, block, timeout):
    """systemctl stop; with block=False systemd only queues the stop job and the call returns at once."""
    try:
        cmd = ["systemctl", "stop", unit] if block else ["systemctl", "stop", "--no-block", unit]
        return subprocess.run(cmd, capture_output=True, timeout=timeout).returncode
    except Exception as e:                                   # noqa: BLE001 - recorded, never fatal
        return f"error:{type(e).__name__}"


def pmb_bytes(root=AUX_RAW):
    """Bytes of the backup stream's files (pmb_*) in the aux namespace; None when it cannot be read."""
    try:
        total = 0
        for d in os.listdir(root):
            if d.startswith("session_"):
                with os.scandir(os.path.join(root, d)) as it:
                    total += sum(e.stat().st_size for e in it if e.name.startswith("pmb_") and e.is_file())
        return total
    except OSError:
        return None


def decide(free_b, main_state, aux_load, aux_state):
    """Which units to stop.  Main: below MIN_FREE_B unless known stopped.  Aux: below AUX_MIN_FREE_B unless the unit
    is known absent (LoadState=not-found) or known stopped; a failed query (missing values) counts as running."""
    stop_main = free_b < MIN_FREE_B and main_state not in STOPPED
    stop_aux = free_b < AUX_MIN_FREE_B and aux_load != "not-found" and aux_state not in STOPPED
    return stop_main, stop_aux


def main():
    now = time.time()
    props = show(UNIT, "ActiveState", "SubState", "NRestarts", "MainPID", "Result")
    aux_props = show(AUX_UNIT, "LoadState", "ActiveState", "NRestarts", "MainPID", "Result")
    free_b = shutil.disk_usage("/").free
    stop_main, stop_aux = decide(free_b, props.get("ActiveState"), aux_props.get("LoadState"),
                                 aux_props.get("ActiveState"))
    rec = {"t": round(now, 3), "unit": props, "free_b": free_b, "guard": None}
    if stop_aux:                                             # queued first, never waited for
        rec["aux_guard"] = {"action": "aux_disk_guard_stop", "free_b": free_b, "min_free_b": AUX_MIN_FREE_B,
                            "stop_rc": stop(AUX_UNIT, block=False, timeout=10)}
    if stop_main:                                            # a failed query also stops
        rec["guard"] = {"action": "disk_guard_stop", "free_b": free_b, "min_free_b": MIN_FREE_B,
                        "stop_rc": stop(UNIT, block=True, timeout=200)}
    if stop_main or stop_aux:
        rec["free_b_after"] = shutil.disk_usage("/").free
    rec.update({"mem_current": read("memory.current"), "mem_peak": read("memory.peak"),
                "mem_events": kv(read("memory.events")),
                "mem_stat": kv(read("memory.stat"), {"anon", "file", "file_dirty", "file_writeback", "shmem"}),
                "mem_pressure": (read("memory.pressure") or "").splitlines(),
                "cpu": kv(read("cpu.stat"), {"usage_usec", "user_usec", "system_usec", "nr_throttled"}),
                "chrony_tracking_csv": run(["chronyc", "-c", "tracking"])})
    if aux_props.get("LoadState") != "not-found":            # rev 7: the second process, when installed
        rec["aux"] = {"unit": aux_props, "mem_current": read("memory.current", AUX_CG),
                      "mem_peak": read("memory.peak", AUX_CG), "mem_events": kv(read("memory.events", AUX_CG)),
                      "mem_stat": kv(read("memory.stat", AUX_CG), {"anon", "file"}),
                      "cpu": kv(read("cpu.stat", AUX_CG), {"usage_usec", "user_usec", "system_usec", "nr_throttled"}),
                      "pmb_local_bytes": pmb_bytes()}
    os.makedirs(OUT, mode=0o700, exist_ok=True)
    with open(os.path.join(OUT, time.strftime("health_%Y%m%d.jsonl", time.gmtime(now))), "a") as f:
        f.write(json.dumps(rec, separators=(",", ":")) + "\n")


if __name__ == "__main__":
    main()
