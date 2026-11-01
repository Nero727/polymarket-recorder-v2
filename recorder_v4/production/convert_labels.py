"""convert_labels.py -- one-time, resumable conversion of the research labels to gzip storage (QMS #178 D1, R2).

The producer and the reader accept both stored forms of a label (eligibility.py / rv4_research.py `Label`: one logical
version per H and k, identity = sha256 of the JSON content).  Install and validate them FIRST; this tool is the
separate, destructive cleanup.  It runs under the eligibility runner's lock (non-blocking: busy -> exit 3, nothing
done) and records every step in LEDGER, one fsynced JSON line each:

  gz       for every version with a plain .json and no .gz: <name>.gz.tmp (gzip, mtime 0) is written, decompressed and
           required to equal the .json's sha256, then linked to <name>.gz.  An existing .gz is never replaced: equal
           content is accepted, a different one stops the run (conflict).  Before each write the disk must keep
           RESERVE bytes free.
  upload   rclone copy --immutable of the .gz files to REMOTE, then ONE listing of REMOTE with md5.
  local    per version with both forms: the .gz's content sha256 equal to the .json's sha256, its md5 equal to the
           remote .gz's md5 -> intent (path, size, sha256, md5, remote md5) fsynced, the .json unlinked, done fsynced.
  remote   per version whose local .json is gone by this tool (ledger) and whose remote .json exists: the remote .gz
           still md5-equal to the local .gz, the remote .json md5-equal to the local .json's md5 recorded in the
           intent -> intent fsynced, `rclone deletefile --drive-use-trash=false` (Drive's trash counts against the
           quota), done fsynced.
A failed check, a failed remote call or a failed ledger write deletes nothing more and exits 2.  Restart: every step is
read again from the files, the remote listing and the ledger; an intent without its done line is reconciled first
(the file gone -> done "reconciled"; still there -> the step is redone with all its checks).

--rollback: for every version stored only as .gz, the plain .json is written from its content (write-once, sha256
checked, the .gz's mtime) so that code reading .json only sees every version again; the .gz files stay.
--dry-run: what each phase would do; nothing written, nothing deleted.
Usage: convert_labels.py LABEL_DIR LEDGER LOCK [--remote R] [--rollback] [--dry-run] [--reserve-gb G]
Exit 0 = done or nothing to do; 2 = stopped (a conflict or a failed check, reported); 3 = the lock is busy.
"""
from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

NAME_RE = re.compile(r"^eligibility_\d{10}_v[1-9]\d*\.json$")
REMOTE = "drive:Recorder v4 quality/labels"
RESERVE_B = 7 * 10 ** 9                                 # the aux guard (6 GB) plus 1 GB


class Stop(Exception):
    """A conflict or a failed check: nothing more is deleted."""


def sha_md5(data: bytes) -> tuple:
    return hashlib.sha256(data).hexdigest(), hashlib.md5(data).hexdigest()


class Ledger:
    def __init__(self, path: Path):
        self.path = path
        path.parent.mkdir(parents=True, exist_ok=True)

    def add(self, rec: dict) -> None:
        """One durable line; any failure raises (and so prevents the deletion that would follow)."""
        rec = {"t": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), **rec}
        with open(self.path, "a") as fh:
            fh.write(json.dumps(rec, sort_keys=True) + "\n")
            fh.flush()
            os.fsync(fh.fileno())

    def lines(self) -> list:
        if not self.path.exists():
            return []
        return [json.loads(x) for x in self.path.read_text().splitlines() if x.strip()]

    def open_intents(self) -> list:
        done = {(r["phase"], r["name"]) for r in self.lines() if r.get("step") == "done"}
        return [r for r in self.lines() if r.get("step") == "intent" and (r["phase"], r["name"]) not in done]

    def local_md5(self) -> dict:
        """name -> the md5 of the local .json, from its local deletion intent."""
        return {r["name"]: r["md5"] for r in self.lines() if r.get("phase") == "local" and r.get("step") == "intent"}


class Remote:
    def __init__(self, target: str = REMOTE):
        self.target = target

    def _rc(self, *args: str, timeout: int = 1800) -> str:
        p = subprocess.run(["rclone", *args], capture_output=True, text=True, timeout=timeout)
        if p.returncode != 0:
            raise Stop(f"rclone {args[0]} exit {p.returncode}: {p.stderr.strip()[-300:]}")
        return p.stdout

    def upload(self, label_dir: Path) -> None:
        self._rc("copy", str(label_dir), self.target, "--immutable", "--include", "eligibility_*.json.gz", "-q")

    def listing(self) -> dict:
        return {f["Name"]: (f.get("Hashes") or {}).get("md5")
                for f in json.loads(self._rc("lsjson", self.target, "--files-only", "--hash"))}

    def delete(self, name: str) -> None:
        self._rc("deletefile", "--drive-use-trash=false", f"{self.target}/{name}")


def lock(path: Path):
    fh = open(path, "a+")
    try:
        import fcntl
        fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except ImportError:                                  # Windows (tests): the same non-blocking exclusive lock
        import msvcrt
        msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
    return fh


def plain_versions(label_dir: Path) -> dict:
    """logical name -> (has .json, has .gz)."""
    out: dict = {}
    for p in label_dir.iterdir():
        name = p.name[:-3] if p.name.endswith(".gz") else p.name
        if NAME_RE.match(name) and p.is_file() and not p.is_symlink():
            j, g = out.get(name, (False, False))
            out[name] = (j or not p.name.endswith(".gz"), g or p.name.endswith(".gz"))
    return out


TMP_RE = re.compile(r"^\.eligibility_\d{10}_v[1-9]\d*\.json(\.gz)?\.tmp\d+$")


def clear_tmp(label_dir: Path) -> int:
    """Remove temporary files of an interrupted write (this tool's or the producer's): under the lock no write runs,
    and a temporary file is never a published version (publication is a hard link to the final name)."""
    n = 0
    for p in label_dir.iterdir():
        if TMP_RE.match(p.name) and p.is_file() and not p.is_symlink():
            p.unlink()
            n += 1
    return n


def gz_content(p: Path) -> bytes:
    return gzip.decompress(p.read_bytes())


def link_once(tmp: Path, target: Path) -> None:
    os.link(tmp, target)                                 # never replaces: FileExistsError if it is there
    tmp.unlink()


class Converter:
    def __init__(self, label_dir: Path, ledger: Ledger, remote, reserve_b: int = RESERVE_B, dry: bool = False,
                 say=print):
        self.dir, self.ledger, self.remote, self.reserve, self.dry, self.say = label_dir, ledger, remote, reserve_b, \
            dry, say

    def free_ok(self) -> bool:
        return shutil.disk_usage(self.dir).free >= self.reserve

    # ---------------------------------------------------------------- gz
    def make_gz(self, name: str) -> None:
        j, g = self.dir / name, self.dir / f"{name}.gz"
        data = j.read_bytes()
        sha = hashlib.sha256(data).hexdigest()
        if g.exists():
            if hashlib.sha256(gz_content(g)).hexdigest() != sha:
                raise Stop(f"{g.name}: exists with different content (conflict)")
            return
        if self.dry:
            self.say(f"would write {g.name}")
            return
        if not self.free_ok():
            raise Stop(f"free space below the reserve ({self.reserve} bytes) before {g.name}")
        tmp = self.dir / f".{g.name}.tmp{os.getpid()}"
        with open(tmp, "wb") as fh:
            fh.write(gzip.compress(data, compresslevel=6, mtime=0))
            fh.flush()
            os.fsync(fh.fileno())
        if hashlib.sha256(gz_content(tmp)).hexdigest() != sha:
            tmp.unlink()
            raise Stop(f"{g.name}: the written gzip does not decompress to the .json")
        link_once(tmp, g)
        self.ledger.add({"phase": "gz", "step": "done", "name": name, "sha256": sha,
                         "gz_md5": hashlib.md5(g.read_bytes()).hexdigest()})

    # ---------------------------------------------------------------- local deletion
    def delete_local(self, name: str, listing: dict) -> None:
        j, g = self.dir / name, self.dir / f"{name}.gz"
        data = j.read_bytes()
        sha, md5 = sha_md5(data)
        gz = g.read_bytes()
        if hashlib.sha256(gzip.decompress(gz)).hexdigest() != sha:
            raise Stop(f"{name}: its two forms differ")
        gz_md5 = hashlib.md5(gz).hexdigest()
        if listing.get(g.name) != gz_md5:
            raise Stop(f"{g.name}: the remote copy is missing or not md5-equal ({listing.get(g.name)} != {gz_md5})")
        if self.dry:
            self.say(f"would delete {name} (local)")
            return
        st = j.stat()
        self.ledger.add({"phase": "local", "step": "intent", "name": name, "path": str(j), "size": st.st_size,
                         "sha256": sha, "md5": md5, "gz_md5": gz_md5, "remote_gz_md5": listing[g.name],
                         "reason": "converted to .gz (QMS #178 D1); the .gz is verified locally and on Drive"})
        j.unlink()
        self.ledger.add({"phase": "local", "step": "done", "name": name})

    # ---------------------------------------------------------------- remote deletion
    def delete_remote(self, name: str, listing: dict, local_md5: dict) -> None:
        g = self.dir / f"{name}.gz"
        gz_md5 = hashlib.md5(g.read_bytes()).hexdigest()
        if listing.get(g.name) != gz_md5:
            raise Stop(f"{g.name}: the remote copy is missing or not md5-equal before deleting the remote {name}")
        if listing.get(name) != local_md5.get(name):
            raise Stop(f"{name}: the remote .json is not md5-equal to the local one recorded at its deletion")
        if self.dry:
            self.say(f"would delete {name} (remote)")
            return
        self.ledger.add({"phase": "remote", "step": "intent", "name": name, "remote": f"{self.remote.target}/{name}",
                         "md5": listing[name], "remote_gz_md5": listing[g.name],
                         "reason": "converted to .gz (QMS #178 D1); the .gz is verified on Drive"})
        self.remote.delete(name)
        self.ledger.add({"phase": "remote", "step": "done", "name": name})

    # ---------------------------------------------------------------- the run
    def reconcile(self, listing) -> None:
        for r in self.ledger.open_intents():
            name = r["name"]
            if r["phase"] == "local" and not (self.dir / name).exists():
                self.ledger.add({"phase": "local", "step": "done", "name": name, "reconciled": True})
            elif r["phase"] == "remote" and name not in listing():
                self.ledger.add({"phase": "remote", "step": "done", "name": name, "reconciled": True})

    def run(self) -> int:
        cache: dict = {}

        def listing():
            if "l" not in cache:
                cache["l"] = self.remote.listing()
            return cache["l"]

        if not self.dry:
            clear_tmp(self.dir)
            self.reconcile(listing)
        vs = plain_versions(self.dir)
        todo = sorted(n for n, (j, g) in vs.items() if j)
        for name in todo:
            self.make_gz(name)
        if self.dry:
            self.say(f"{len(todo)} versions with a plain .json; the upload and the deletions follow in a real run")
            return 0
        if todo:
            self.remote.upload(self.dir)
            cache.pop("l", None)
        lst = listing()
        for name in todo:
            self.delete_local(name, lst)
        local_md5 = self.ledger.local_md5()
        gone = sorted(n for n in local_md5 if not (self.dir / n).exists() and (self.dir / f"{n}.gz").exists())
        for name in gone:
            if name in lst:
                self.delete_remote(name, lst, local_md5)
        self.say(f"converted {len(todo)} local, {sum(1 for n in gone if n in lst)} remote")
        return 0

    def rollback(self) -> int:
        n = 0
        if not self.dry:
            clear_tmp(self.dir)
        for name, (j, g) in sorted(plain_versions(self.dir).items()):
            if j or not g:
                continue
            src = self.dir / f"{name}.gz"
            data = gz_content(src)
            if self.dry:
                self.say(f"would write {name}")
                continue
            tmp = self.dir / f".{name}.tmp{os.getpid()}"
            with open(tmp, "wb") as fh:
                fh.write(data)
                fh.flush()
                os.fsync(fh.fileno())
            if hashlib.sha256(tmp.read_bytes()).hexdigest() != hashlib.sha256(data).hexdigest():
                tmp.unlink()
                raise Stop(f"{name}: the written .json does not equal the .gz's content")
            st = src.stat()
            os.utime(tmp, ns=(st.st_atime_ns, st.st_mtime_ns))
            link_once(tmp, self.dir / name)
            self.ledger.add({"phase": "rollback", "step": "done", "name": name,
                             "sha256": hashlib.sha256(data).hexdigest()})
            n += 1
        self.say(f"rollback: {n} plain .json written")
        return 0


def main(argv=None, remote=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("label_dir")
    ap.add_argument("ledger")
    ap.add_argument("lock")
    ap.add_argument("--remote", default=REMOTE)
    ap.add_argument("--rollback", action="store_true")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--reserve-gb", type=float, default=RESERVE_B / 1e9)
    a = ap.parse_args(argv)
    try:
        held = lock(Path(a.lock))
    except OSError:
        print("convert_labels: the eligibility lock is busy; nothing done")
        return 3
    try:
        c = Converter(Path(a.label_dir), Ledger(Path(a.ledger)), remote or Remote(a.remote),
                      reserve_b=int(a.reserve_gb * 1e9), dry=a.dry_run)
        return c.rollback() if a.rollback else c.run()
    except (Stop, OSError, ValueError, EOFError) as e:
        print(f"convert_labels: STOPPED: {type(e).__name__}: {e}")
        return 2
    finally:
        held.close()


if __name__ == "__main__":
    sys.exit(main())
