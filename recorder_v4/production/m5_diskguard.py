"""m5 disk guard (operator go 2026-12-04), run every minute as root by /etc/cron.d/rv4-m5-diskguard.

rv4prod-watch guards only recorder_v4 (below 1.5 GB free) and recorder_v4_aux (below 6 GB).  This stops
recorder_v4_m5 cleanly (systemctl stop --no-block; Restart=always does not restart an explicit stop, and the unit's
ExecCondition refuses a start below 2.5 GB) when free space on / falls below 6 GB and m5 is not known to be stopped;
a failed state query counts as running.  Without it, a nightly upload that stops deleting (Drive full, gdrive error)
would let m5 fill the disk in a few days.  It never deletes anything and never touches another unit.  Every stop is
written to syslog (tag rv4-m5-diskguard)."""
import shutil, subprocess, syslog

UNIT = "recorder_v4_m5.service"
MIN_FREE_B = 6_000_000_000
STOPPED = ("inactive", "failed")


def main() -> int:
    free = shutil.disk_usage("/").free
    if free >= MIN_FREE_B:
        return 0
    q = subprocess.run(["systemctl", "show", "-p", "ActiveState", "--value", UNIT], capture_output=True, text=True)
    if q.returncode == 0 and q.stdout.strip() in STOPPED:
        return 0
    r = subprocess.run(["systemctl", "stop", "--no-block", UNIT], capture_output=True, text=True)
    syslog.openlog("rv4-m5-diskguard")
    syslog.syslog(syslog.LOG_WARNING, f"free {free} B below {MIN_FREE_B} B: systemctl stop --no-block {UNIT} "
                                      f"-> exit {r.returncode}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
