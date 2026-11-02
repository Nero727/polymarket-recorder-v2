"""soak_identity.py -- the configuration identity of the soak (DESIGN_SOAK.md E1, QMS #180r1 R7): sha256 over an
ENUMERATED inventory of code and configuration, never generated data or logs.

Inventory:
  code: every file /home/ubuntu/rv4/SHA256SUMS and /home/ubuntu/rv4_7b/SHA256SUMS list, and each manifest; the shared
        venv's `pip freeze` text; /home/ubuntu/rv4_quality/*.py and *.sh (top level); /usr/local/lib/rv4prod/* (files,
        no __pycache__); /home/ubuntu/.config/gdrive/*.sh;
  configuration: `systemctl cat` of recorder_v4, recorder_v4_aux, rv4-wslag, rv4prod-watch.service and .timer (the
        unit files and every drop-in, with their paths); /etc/cron.d/rv4-*; the ubuntu crontab; the needrestart
        override and chrony.conf; /etc/recorder_v4.env by its sha256 only (its content is never read into the record).
  Excluded as data and logs: the data directories of /home/ubuntu/rv4_quality, *.log, /var/lib/rv4_*, /srv.
A missing inventory member is recorded as null: a deviation, never skipped.
Usage (root): soak_identity.py --print | --snapshot DIR   (a snapshot is written when the identity changes, and by the
first run of every UTC day, so each day has one: identity_<UTC>.json; the latest is DIR/current.json).  Exit 0 = ok,
1 = error.
"""
from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Callable, Optional

H = Path("/home/ubuntu")
UNITS = ("recorder_v4.service", "recorder_v4_aux.service", "rv4-wslag.service", "rv4prod-watch.service",
         "rv4prod-watch.timer")
FILES = ("/etc/needrestart/conf.d/rv4_recorders.conf", "/etc/chrony/chrony.conf", "/etc/recorder_v4.env")
DAY_S = 86400


def sha_file(p: Path) -> Optional[str]:
    try:
        h = hashlib.sha256()
        with open(p, "rb") as fh:
            for b in iter(lambda: fh.read(1 << 20), b""):
                h.update(b)
        return h.hexdigest()
    except OSError:
        return None


def sha_text(s: str) -> str:
    return hashlib.sha256(s.encode()).hexdigest()


def run_text(args: list) -> Optional[str]:
    try:
        return subprocess.run(args, check=True, capture_output=True, text=True, timeout=120).stdout
    except (OSError, subprocess.SubprocessError):
        return None


def inventory(root: Path = Path("/"), run: Callable = run_text) -> dict:
    """{name: sha256 or None}, names sorted; paths relative to root (a test can point root at a fixture tree)."""
    def r(p: str) -> Path:
        return root / p.lstrip("/")
    items = {}
    for pkg in ("rv4", "rv4_7b"):
        man = r(f"/home/ubuntu/{pkg}/SHA256SUMS")
        items[f"code:{pkg}/SHA256SUMS"] = sha_file(man)
        try:
            names = [line.split(None, 1)[1].lstrip("*") for line in man.read_text().splitlines() if line.strip()]
        except OSError:
            names = []
        for n in names:
            items[f"code:{pkg}/{n}"] = sha_file(r(f"/home/ubuntu/{pkg}/{n}"))
    freeze = run([str(r("/home/ubuntu/rv4/.venv/bin/python")), "-m", "pip", "freeze"])
    items["code:venv pip freeze"] = sha_text(freeze) if freeze is not None else None
    for pat in ("*.py", "*.sh"):
        for p in sorted(r("/home/ubuntu/rv4_quality").glob(pat)):
            items[f"code:rv4_quality/{p.name}"] = sha_file(p)
    for p in sorted(r("/usr/local/lib/rv4prod").glob("*")):
        if p.is_file():
            items[f"code:rv4prod/{p.name}"] = sha_file(p)
    for p in sorted(r("/home/ubuntu/.config/gdrive").glob("*.sh")):
        items[f"code:gdrive/{p.name}"] = sha_file(p)
    for u in UNITS:
        t = run(["systemctl", "cat", u])
        items[f"config:systemctl cat {u}"] = sha_text(t) if t is not None else None
    for p in sorted(r("/etc/cron.d").glob("rv4-*")):
        items[f"config:cron.d/{p.name}"] = sha_file(p)
    ct = run(["crontab", "-l", "-u", "ubuntu"])
    items["config:crontab ubuntu"] = sha_text(ct) if ct is not None else None
    for f in FILES:
        items[f"config:{f}"] = sha_file(r(f))
    return dict(sorted(items.items()))


def identity(items: dict) -> str:
    return sha_text(json.dumps(items, sort_keys=True))


def snapshot(d: Path, items: dict, now: float) -> bool:
    """Write identity_<UTC>.json and current.json when the identity changed or the UTC day did (soak_check reads
    each day's own snapshots, so a 24 h interval drifting past midnight would leave a day without one); True when
    written."""
    d.mkdir(parents=True, exist_ok=True)
    rec = {"tool": "soak_identity.py", "t": now, "identity": identity(items), "items": items}
    cur = d / "current.json"
    try:
        old = json.loads(cur.read_text())
    except (OSError, ValueError):
        old = None
    if old and old.get("identity") == rec["identity"] and now // DAY_S == old.get("t", 0) // DAY_S:
        return False
    data = (json.dumps(rec, indent=1, sort_keys=True) + "\n").encode()
    name = d / f"identity_{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime(now))}.json"
    for p in (name, cur):
        tmp = p.with_name("." + p.name + ".tmp")
        tmp.write_bytes(data)
        os.replace(tmp, p)
    return True


def main(argv: list) -> int:
    if argv == ["--print"]:
        items = inventory()
        print(json.dumps({"identity": identity(items), "items": items}, indent=1, sort_keys=True))
        return 0
    if len(argv) == 2 and argv[0] == "--snapshot":
        snapshot(Path(argv[1]), inventory(), time.time())
        return 0
    print(__doc__)
    return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
