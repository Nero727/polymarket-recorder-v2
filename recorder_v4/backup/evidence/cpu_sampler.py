"""Per-second CPU of one process (total and per thread) and of the whole box, for N seconds.  Read-only (/proc).
Usage: python3 cpu_sampler.py PID SECONDS"""
import os
import sys
import time

pid, n = int(sys.argv[1]), int(sys.argv[2])
hz = os.sysconf("SC_CLK_TCK")


def proc_ticks(path):
    f = open(path).read().rsplit(")", 1)[1].split()
    return int(f[11]) + int(f[12])                    # utime + stime


def box():
    v = [int(x) for x in open("/proc/stat").readline().split()[1:]]
    return sum(v), v[3] + v[4]                        # total, idle + iowait


def threads():
    out = {}
    for tid in os.listdir(f"/proc/{pid}/task"):
        try:
            out[tid] = proc_ticks(f"/proc/{pid}/task/{tid}/stat")
        except (OSError, IndexError):
            pass
    return out


prev_p, prev_t, prev_b = proc_ticks(f"/proc/{pid}/stat"), threads(), box()
for _ in range(n):
    time.sleep(1.0)
    p, t, b = proc_ticks(f"/proc/{pid}/stat"), threads(), box()
    cpu = 100.0 * (p - prev_p) / hz
    busy = 100.0 * (1 - (b[1] - prev_b[1]) / max(1, b[0] - prev_b[0])) * os.cpu_count()
    top = sorted(((t[k] - prev_t.get(k, t[k])) * 100.0 / hz, k) for k in t)[-3:]
    print(f"{time.strftime('%H:%M:%S', time.gmtime())} recorder {cpu:5.1f}% | box {busy:5.1f}% of {os.cpu_count()*100}% | "
          f"top threads " + " ".join(f"{tid}:{c:.0f}%" for c, tid in reversed(top)), flush=True)
    prev_p, prev_t, prev_b = p, t, b
