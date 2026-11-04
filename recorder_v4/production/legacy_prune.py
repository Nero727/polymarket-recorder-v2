"""legacy_prune.py -- daily discard of the main recorder's closed old-format log files (QMS #178 D3, R4).

Operator decision 2026-11-01: Task 7 is retired and the Task 7 data it did not use is deleted.  The main recorder still
writes its old-format log (/var/lib/polybot_recorder/raw_v4: one file per day, gzipped at the midnight rotation), and
nothing uploads or reads it any more.  This is an INTENTIONAL, IRREVERSIBLE DISCARD, not a verified backup prune: the
market data is also in the v4 raw tree, but no copy of these files is kept anywhere.
A file is deleted only when ALL hold, in this run:
  - it is a regular file (not a symlink, one link) directly in DIR, named recorder_<session>_<YYYYMMDD>.jsonl.gz, or
    recorder_<session>_<YYYYMMDD>.jsonl: the uncompressed day file of a session that ended before the midnight
    rotation could gzip it (E0 on 11-01, the resize on 11-02; #186), the same log under the same decision;
  - its day is after 20261004 (Task 7 used 2026-09-16 .. 2026-10-04: nothing of that period is ever eligible) and
    before today (UTC), and its mtime is older than MIN_AGE_S (6 h);
  - no process has it open: every /proc/<pid>/fd entry is inspected; an inspection error other than a process or
    descriptor that vanished meanwhile stops the whole run (fail closed);
  - its identity (device, inode, size, mtime) is the same at the inspection, after hashing and just before the unlink,
    which goes through the directory's own descriptor (no path is followed).
Deletion: an intent line (path, size, sha256, device, inode, mtime, reason) is fsynced, the file unlinked, a done line
fsynced; an intent without its done line is reconciled at the next start.  A failed ledger write deletes nothing.
Runs as root (the files belong to the capture user).  Usage: legacy_prune.py DIR LEDGER [--dry-run]
Exit 0 = ok; 2 = stopped (reported).
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import stat
import sys
import time
from pathlib import Path

NAME_RE = re.compile(r"^recorder_\d+_(\d{8})\.jsonl(?:\.gz)?$")   # #186: also an unrotated day file
TASK7_LAST_DAY = "20261004"
MIN_AGE_S = 6 * 3600
REASON = ("intentional irreversible discard (operator decision 2026-11-01): the main recorder's old-format log; "
          "Task 7 retired; not a backup prune")


class Stop(Exception):
    pass


def fsync_dir(d: Path) -> None:
    """Make the directory's entries durable (#178r1-5); failures raise.  Windows (the tests) cannot open a directory."""
    if os.name == "nt":
        return
    fd = os.open(d, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class Ledger:
    def __init__(self, path: Path):
        self.path = path
        self.durable = False             # this process has fsynced the ledger's entry and every ancestor directory

    def add(self, rec: dict) -> None:
        """One durable line (#178r1-5, #178r2-1): the line is fsynced, and before THIS process's first line counts,
        the ledger's directory and every ancestor directory are fsynced too, whether this run created them or an
        earlier, failed one did: existence is never taken for durability.  Any failure raises, so the deletion that
        would follow never happens (the intent is always written before its deletion)."""
        rec = {"t": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), **rec}
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with open(self.path, "a") as fh:
            fh.write(json.dumps(rec, sort_keys=True) + "\n")
            fh.flush()
            os.fsync(fh.fileno())
        if not self.durable:
            for d in (self.path.parent, *self.path.parent.parents):
                fsync_dir(d)
            self.durable = True

    def lines(self) -> list:
        return [json.loads(x) for x in self.path.read_text().splitlines() if x.strip()] if self.path.exists() else []

    def open_intents(self) -> list:
        done = {r["path"] for r in self.lines() if r.get("step") == "done"}
        return [r for r in self.lines() if r.get("step") == "intent" and r["path"] not in done]


def open_files(proc: Path = Path("/proc")) -> set:
    """{(device, inode)} of every file any process holds open.  Stop on any inspection error except a vanished process
    or descriptor."""
    out = set()
    try:
        pids = [p for p in os.listdir(proc) if p.isdigit()]
    except OSError as e:
        raise Stop(f"cannot list {proc}: {e}") from None
    for pid in pids:
        fd_dir = proc / pid / "fd"
        try:
            fds = os.listdir(fd_dir)
        except (FileNotFoundError, ProcessLookupError):
            continue                                                # the process exited meanwhile
        except OSError as e:
            raise Stop(f"cannot inspect {fd_dir}: {e}") from None
        for fd in fds:
            try:
                s = os.stat(fd_dir / fd)
            except (FileNotFoundError, ProcessLookupError):
                continue
            except OSError as e:
                raise Stop(f"cannot inspect {fd_dir / fd}: {e}") from None
            out.add((s.st_dev, s.st_ino))
    return out


def ident(s) -> tuple:
    return s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns


def run(d: Path, ledger: Ledger, opened=open_files, now=None, dry=False, say=print) -> int:
    now = time.time() if now is None else now
    today = time.strftime("%Y%m%d", time.gmtime(now))
    for r in ([] if dry else ledger.open_intents()):                # reconcile an interrupted deletion (never dry)
        if not Path(r["path"]).exists():
            ledger.add({"step": "done", "path": r["path"], "reconciled": True})
    dfd = os.open(d, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0))
    try:
        cands = []
        for name in sorted(os.listdir(d)):
            m = NAME_RE.match(name)
            if not m or not (TASK7_LAST_DAY < m.group(1) < today):
                continue
            s = os.lstat(d / name)
            if not stat.S_ISREG(s.st_mode) or s.st_nlink != 1 or now - s.st_mtime < MIN_AGE_S:
                continue
            cands.append((name, s))
        if not cands:
            say("legacy_prune: nothing to discard")
            return 0
        held = opened()                                             # fail closed: Stop propagates
        n = 0
        for name, s in cands:
            p = d / name
            if (s.st_dev, s.st_ino) in held:
                say(f"legacy_prune: kept {name}: open by a process")
                continue
            h = hashlib.sha256()
            with open(p, "rb") as fh:
                for b in iter(lambda: fh.read(1 << 20), b""):
                    h.update(b)
            if dry:
                say(f"legacy_prune: would discard {name} ({s.st_size} bytes)")
                continue
            now_open = opened()                                     # inspected again, then the identity taken
            s2 = os.lstat(p)
            if ident(s2) != ident(s) or (s2.st_dev, s2.st_ino) in now_open:
                say(f"legacy_prune: kept {name}: changed or opened since its check")
                continue
            ledger.add({"step": "intent", "path": str(p), "size": s.st_size, "sha256": h.hexdigest(),
                        "device": s.st_dev, "inode": s.st_ino, "mtime_ns": s.st_mtime_ns, "reason": REASON})
            if ident(os.stat(name, dir_fd=dfd, follow_symlinks=False)) != ident(s):
                raise Stop(f"{name}: its identity changed after the intent; nothing deleted")
            os.unlink(name, dir_fd=dfd)
            ledger.add({"step": "done", "path": str(p)})
            n += 1
        say(f"legacy_prune: discarded {n} of {len(cands)}")
        return 0
    finally:
        os.close(dfd)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("dir")
    ap.add_argument("ledger")
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args(argv)
    try:
        return run(Path(a.dir), Ledger(Path(a.ledger)), dry=a.dry_run)
    except (Stop, OSError, ValueError) as e:
        print(f"legacy_prune: STOPPED: {type(e).__name__}: {e}")
        return 2


if __name__ == "__main__":
    sys.exit(main())
