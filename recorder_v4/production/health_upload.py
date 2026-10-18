"""health_upload.py -- keeps the Drive copy of the health folder current, append-only files included (QMS #151, R3).

coverage_hourly.sh uploaded HEALTH with `rclone copy --immutable`, which refuses a file that changed: every file that
grows (aux_interruptions.jsonl, service_check.jsonl, and now session_boot_<D>.jsonl) stayed on Drive as it was at its
first upload (found 2026-10-18: Drive 860 and 807 bytes against 1701 and 2572 on the box).  This replaces that line.
Per regular local file (names starting with "." are skipped), from a snapshot copy taken first:
  - not on Drive: uploaded with --ignore-existing (a file that appeared there meanwhile is kept, and reported);
  - on Drive with the snapshot's size and md5: nothing to do;
  - on Drive and a strict prefix of the snapshot (smaller, and its md5 equals the md5 of the snapshot's first that many
    bytes): replaced by the snapshot -- append-only growth -- after listing it once more and finding it unchanged;
  - otherwise (larger, rewritten, or no md5 on Drive): never overwritten.  The snapshot goes beside it as
    <name>.conflict_<first 12 hex of its md5>, with --ignore-existing; a conflict name already holding other bytes
    is never overwritten either.  Every conflict is reported.
Every upload is verified by listing again (size and md5 of the snapshot).
Single writer: only this tool, under coverage_hourly.sh's lock, writes into the Drive folder.  A listing is not a
compare-and-swap, so the prefix replacement relies on that; another writer changing a file between the second listing
and the replacement would not be detected.
Usage: health_upload.py LOCAL_DIR REMOTE     Exit 0 = every file current; 1 = a failure or a conflict (reported).
"""
from __future__ import annotations

import hashlib
import json
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Callable


def rclone(args: list) -> str:
    return subprocess.run(["rclone"] + args, capture_output=True, text=True, timeout=600, check=True).stdout


def listing(remote: str, run: Callable = rclone) -> dict:
    """{name: (size, md5 or None)} of the files directly in REMOTE."""
    out = json.loads(run(["lsjson", "--files-only", "--max-depth", "1", "--hash", "--hash-type", "md5", remote]) or "[]")
    return {o["Name"]: (int(o["Size"]), (o.get("Hashes") or {}).get("md5")) for o in out}


def md5_prefix(p: Path, n: int) -> str:
    h, left = hashlib.md5(), n
    with open(p, "rb") as fh:
        while left > 0:
            b = fh.read(min(left, 1 << 20))
            if not b:
                break
            h.update(b)
            left -= len(b)
    return h.hexdigest()


def upload(snap: Path, remote: str, name: str, size: int, md5: str, run: Callable, replace: bool = False) -> None:
    """Copies snap to REMOTE/name (no-clobber unless replace) and verifies the result by a new listing."""
    run(["copyto"] + ([] if replace else ["--ignore-existing"]) + [str(snap), f"{remote}/{name}"])
    got = listing(remote, run).get(name)
    if got != (size, md5):
        raise RuntimeError(f"{name}: Drive has {got} after the upload, not {(size, md5)}"
                           + ("" if replace else " (an existing file there was kept)"))


def sync(local: Path, remote: str, run: Callable = rclone, log: Callable = print) -> int:
    have = listing(remote, run)
    bad = 0
    with tempfile.TemporaryDirectory() as td:
        for p in sorted(x for x in local.iterdir() if x.is_file() and not x.name.startswith(".")):
            snap = Path(td) / p.name
            shutil.copyfile(p, snap)
            size, md5 = snap.stat().st_size, md5_prefix(snap, snap.stat().st_size)
            try:
                if p.name not in have:
                    upload(snap, remote, p.name, size, md5, run)
                    log(f"{p.name}: uploaded ({size} bytes)")
                    continue
                r_size, r_md5 = have[p.name]
                if (r_size, r_md5) == (size, md5):
                    continue
                if r_md5 and r_size < size and md5_prefix(snap, r_size) == r_md5:
                    now = listing(remote, run).get(p.name)
                    if now != (r_size, r_md5):
                        raise RuntimeError(f"the Drive copy changed since the listing ({now}); not replaced")
                    upload(snap, remote, p.name, size, md5, run, replace=True)
                    log(f"{p.name}: grown {r_size} -> {size} bytes; Drive copy replaced (it was a prefix)")
                    continue
                cname = f"{p.name}.conflict_{md5[:12]}"
                if cname not in have:
                    upload(snap, remote, cname, size, md5, run)
                    where = f"the local file is on Drive as {cname}"
                elif have[cname] == (size, md5):
                    where = f"the local file is on Drive as {cname} already"
                else:
                    where = f"{cname} on Drive holds other bytes {have[cname]} and is kept; the local file is NOT on Drive"
                log(f"{p.name}: CONFLICT -- the Drive copy ({r_size} bytes, md5 {r_md5}) is not a prefix of the local "
                    f"file ({size} bytes) and is kept; {where}")
                bad = 1
            except Exception as e:  # noqa: BLE001 - this file is retried next run; the others go on
                log(f"{p.name}: upload failed: {e!r}"[:400])
                bad = 1
    return bad


def main(argv: list) -> int:
    if len(argv) != 2:
        print(__doc__.strip().splitlines()[-1])
        return 1
    stamp = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    try:
        return sync(Path(argv[0]), argv[1].rstrip("/"), log=lambda s: print(f"{stamp} health {s}", flush=True))
    except Exception as e:  # noqa: BLE001 - the listing failed: nothing uploaded, next run retries
        print(f"{stamp} health listing failed: {e!r}"[:400], flush=True)
        return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
