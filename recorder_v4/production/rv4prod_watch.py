"""rv4prod-watch: one health line per run (a systemd timer runs it every 60 s as root) plus a disk guard.

Records what QMS #105 Q3 asks for during natural capture: the unit's state and restarts, cgroup memory.current /
memory.peak / memory.events / memory.stat (anon, file) / memory.pressure, CPU usage, free disk and the chrony tracking
line.  Read-only, except the disk guard: if free space on / falls below MIN_FREE_B and recorder_v4 is not known to be
stopped (including when the state query fails), it stops the unit cleanly (systemctl stop; Restart=always does not
restart an explicit stop) so the root filesystem never fills.
Rev 7: the same line also records the second capture process (recorder_v4_aux) under "aux", and a second, higher
disk guard stops ONLY the aux process below AUX_MIN_FREE_B, so the main recorder keeps its reserve (QMS #117r1 S1-R2).
It never deletes anything.  Output: /var/lib/rv4prod_health/health_YYYYMMDD.jsonl (UTC day), root-only."""
import json, os, shutil, subprocess, time

UNIT = "recorder_v4.service"
CG = "/sys/fs/cgroup/system.slice/" + UNIT
OUT = "/var/lib/rv4prod_health"
MIN_FREE_B = 1_500_000_000
AUX_UNIT = "recorder_v4_aux.service"                         # rev 7
AUX_CG = "/sys/fs/cgroup/system.slice/" + AUX_UNIT
AUX_MIN_FREE_B = 4_000_000_000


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


now = time.time()
props = dict(line.split("=", 1) for line in run(["systemctl", "show", UNIT, "-p", "ActiveState", "-p", "SubState",
                                                  "-p", "NRestarts", "-p", "MainPID", "-p", "Result"]).splitlines()
             if "=" in line)
free_b = shutil.disk_usage("/").free
rec = {"t": round(now, 3), "unit": props, "free_b": free_b,
       "mem_current": read("memory.current"), "mem_peak": read("memory.peak"),
       "mem_events": kv(read("memory.events")),
       "mem_stat": kv(read("memory.stat"), {"anon", "file", "file_dirty", "file_writeback", "shmem"}),
       "mem_pressure": (read("memory.pressure") or "").splitlines(),
       "cpu": kv(read("cpu.stat"), {"usage_usec", "user_usec", "system_usec", "nr_throttled"}),
       "chrony_tracking_csv": run(["chronyc", "-c", "tracking"]),
       "guard": None}
aux_props = dict(line.split("=", 1) for line in run(["systemctl", "show", AUX_UNIT, "-p", "LoadState", "-p",
                                                      "ActiveState", "-p", "NRestarts", "-p", "MainPID", "-p",
                                                      "Result"]).splitlines() if "=" in line)
if aux_props.get("LoadState") == "loaded":                   # rev 7: the second process, when installed
    rec["aux"] = {"unit": aux_props, "mem_current": read("memory.current", AUX_CG),
                  "mem_peak": read("memory.peak", AUX_CG), "mem_events": kv(read("memory.events", AUX_CG)),
                  "mem_stat": kv(read("memory.stat", AUX_CG), {"anon", "file"}),
                  "cpu": kv(read("cpu.stat", AUX_CG), {"usage_usec", "user_usec", "system_usec", "nr_throttled"}),
                  "guard": None}
    if free_b < AUX_MIN_FREE_B and aux_props.get("ActiveState") not in ("inactive", "failed"):
        rec["aux"]["guard"] = {"action": "aux_disk_guard_stop", "free_b": free_b, "min_free_b": AUX_MIN_FREE_B,
                               "stop_rc": subprocess.run(["systemctl", "stop", AUX_UNIT], timeout=200).returncode}
if free_b < MIN_FREE_B and props.get("ActiveState") not in ("inactive", "failed"):   # a failed query also stops
    rec["guard"] = {"action": "disk_guard_stop", "free_b": free_b, "min_free_b": MIN_FREE_B,
                    "stop_rc": subprocess.run(["systemctl", "stop", UNIT], timeout=200).returncode}
os.makedirs(OUT, mode=0o700, exist_ok=True)
with open(os.path.join(OUT, time.strftime("health_%Y%m%d.jsonl", time.gmtime(now))), "a") as f:
    f.write(json.dumps(rec, separators=(",", ":")) + "\n")
