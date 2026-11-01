"""prune_rpc.py -- local pruning of the chain check's RPC evidence once it is consumed and on Drive (QMS #178 D2, R3, R4).

pm_chain_check.py writes pm_chain_<W>_rpc_<attempt>.jsonl.gz once per attempt and names the resolving attempt's file in
its report (pm_chain_<W>.json: rpc_evidence {name, sha256}).  Its one later reader is chain_recovered.py, which
verifies that file and writes chain_recovered_<W>.jsonl once; an `input_failed` written for missing evidence is final.
So a report-bound evidence file E is deleted from the box only when ALL hold, checked in this run under the pm_chain
runner's lock (non-blocking: busy -> exit 3, nothing done):
  1. the report pm_chain_<W>.json names E, and E's sha256 equals the report's;
  2. chain_recovered_<W>.jsonl exists, its header's status is recovered, no_certain_miss or inconclusive (never
     input_failed), its inputs.result.sha256 equals the report's current sha256 and its inputs.evidence equals
     {name: E, sha256: the report's};
  3. Drive "Recorder v4 quality/pm_chain" holds E and the report md5-equal to the local files, and Drive
     "Recorder v4 quality/chain_recovered" holds chain_recovered_<W>.jsonl md5-equal to the local file;
  4. the report file is older than MIN_AGE_S (7 days).
An evidence file no report names (an earlier attempt), or one whose conditions cannot all be established, is kept.
Deletion: an intent line (path, size, sha256, md5, Drive md5s, report sha256, recovered status, reason) is fsynced,
the file unlinked, a done line fsynced; an intent without its done line is reconciled at the next start.  A failed
ledger write deletes nothing.
Later recovery or audit: the report names E and its sha256; E stays on Drive at "Recorder v4 quality/pm_chain/E".
Download it beside the report and check its sha256 before use (chain_recovered.py checks it itself).
Usage: prune_rpc.py CHAIN_DIR RECOVERED_DIR LEDGER LOCK [--dry-run]
Exit 0 = ok; 2 = stopped (an error, reported); 3 = the lock is busy.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path

MIN_AGE_S = 7 * 86400
REMOTE_CHAIN = "drive:Recorder v4 quality/pm_chain"
REMOTE_RECOVERED = "drive:Recorder v4 quality/chain_recovered"
REPORT_RE = re.compile(r"^pm_chain_(\d+)\.json$")
EVIDENCE_RE = re.compile(r"^pm_chain_\d+_rpc_[A-Za-z0-9_.-]+\.jsonl\.gz$")
CONSUMED = ("recovered", "no_certain_miss", "inconclusive")
REASON = "verified prune (QMS #178 D2): consumed by chain_recovered.py and md5-equal on Drive"


class Stop(Exception):
    pass


def digests(p: Path) -> tuple:
    s, m = hashlib.sha256(), hashlib.md5()
    with open(p, "rb") as fh:
        for b in iter(lambda: fh.read(1 << 20), b""):
            s.update(b)
            m.update(b)
    return s.hexdigest(), m.hexdigest()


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


def rclone_md5(target: str) -> dict:
    p = subprocess.run(["rclone", "lsjson", target, "--files-only", "--hash"], capture_output=True, text=True,
                       timeout=900)
    if p.returncode != 0:
        raise Stop(f"rclone lsjson {target} exit {p.returncode}: {p.stderr.strip()[-300:]}")
    return {f["Name"]: (f.get("Hashes") or {}).get("md5") for f in json.loads(p.stdout)}


def lock(path: Path):
    fh = open(path, "a+")
    try:
        import fcntl
        fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except ImportError:
        import msvcrt
        msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
    return fh


def header(p: Path):
    with open(p) as fh:
        return json.loads(fh.readline())


def candidates(chain_dir: Path, rec_dir: Path, now: float) -> tuple:
    """([(evidence path, why ok facts)], [(name, why kept)]) from the local files only (conditions 1, 2, 4)."""
    ok, kept = [], []
    named = set()
    for rp in sorted(chain_dir.iterdir()):
        m = REPORT_RE.match(rp.name)
        if not m or not rp.is_file():
            continue
        w = m.group(1)
        try:
            ev = json.loads(rp.read_text()).get("rpc_evidence") or {}
        except (OSError, ValueError) as e:
            kept.append((rp.name, f"report unreadable: {type(e).__name__}"))
            continue
        name = ev.get("name")
        if not name:
            continue
        named.add(name)
        e = chain_dir / name
        if not EVIDENCE_RE.match(name) or not e.exists():
            continue                                                # already pruned, or never there
        if e.is_symlink() or not e.is_file():
            kept.append((name, "not a regular file"))
            continue
        if now - rp.stat().st_mtime < MIN_AGE_S:
            kept.append((name, "report younger than 7 days"))
            continue
        e_sha, e_md5 = digests(e)
        if e_sha != ev.get("sha256"):
            kept.append((name, "sha256 differs from the report's"))
            continue
        rec = rec_dir / f"chain_recovered_{w}.jsonl"
        if not rec.is_file():
            kept.append((name, "no chain_recovered output yet"))
            continue
        try:
            h = header(rec)
        except (OSError, ValueError) as ex:
            kept.append((name, f"chain_recovered header unreadable: {type(ex).__name__}"))
            continue
        r_sha, r_md5 = digests(rp)
        inp = h.get("inputs") or {}
        if h.get("status") not in CONSUMED:
            kept.append((name, f"chain_recovered status {h.get('status')!r}"))
            continue
        if (inp.get("result") or {}).get("sha256") != r_sha:
            kept.append((name, "chain_recovered is bound to another report"))
            continue
        if inp.get("evidence") != {"name": name, "sha256": ev.get("sha256")}:
            kept.append((name, "chain_recovered is bound to other evidence"))
            continue
        ok.append((e, {"sha256": e_sha, "md5": e_md5, "size": e.stat().st_size, "report": rp.name,
                       "report_sha256": r_sha, "report_md5": r_md5, "recovered": rec.name,
                       "recovered_md5": digests(rec)[1], "recovered_status": h.get("status")}))
    for e in sorted(chain_dir.glob("pm_chain_*_rpc_*.jsonl.gz")):
        if e.name not in named:
            kept.append((e.name, "no report names it (kept)"))
    return ok, kept


def run(chain_dir: Path, rec_dir: Path, ledger: Ledger, listing=rclone_md5, now=None, dry=False, say=print) -> int:
    now = time.time() if now is None else now
    for r in ([] if dry else ledger.open_intents()):                # reconcile an interrupted deletion (never dry)
        if not Path(r["path"]).exists():
            ledger.add({"step": "done", "path": r["path"], "reconciled": True})
    ok, kept = candidates(chain_dir, rec_dir, now)
    if not ok:
        say(f"prune_rpc: nothing to prune ({len(kept)} kept)")
        return 0
    remote_chain, remote_rec = listing(REMOTE_CHAIN), listing(REMOTE_RECOVERED)
    n = would = 0
    for e, f in ok:
        if remote_chain.get(e.name) != f["md5"] or remote_chain.get(f["report"]) != f["report_md5"] \
                or remote_rec.get(f["recovered"]) != f["recovered_md5"]:
            say(f"prune_rpc: kept {e.name}: not md5-equal on Drive (evidence, report or chain_recovered)")
            continue
        if dry:
            say(f"prune_rpc: would delete {e.name}")
            would += 1
            continue
        st = e.stat()
        if (st.st_size, digests(e)[0]) != (f["size"], f["sha256"]):
            say(f"prune_rpc: kept {e.name}: changed since its check")
            continue
        ledger.add({"step": "intent", "path": str(e), **f, "drive_md5": remote_chain[e.name],
                    "drive_report_md5": remote_chain[f["report"]], "drive_recovered_md5": remote_rec[f["recovered"]],
                    "reason": REASON})
        e.unlink()
        ledger.add({"step": "done", "path": str(e)})
        n += 1
    say(f"prune_rpc: {'would delete' if dry else 'deleted'} {would if dry else n}, "
        f"kept {len(kept) + len(ok) - (would if dry else n)}")
    return 0


def main(argv=None, listing=rclone_md5) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("chain_dir")
    ap.add_argument("recovered_dir")
    ap.add_argument("ledger")
    ap.add_argument("lock")
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args(argv)
    try:
        held = lock(Path(a.lock))
    except OSError:
        print("prune_rpc: the pm_chain lock is busy; nothing done")
        return 3
    try:
        return run(Path(a.chain_dir), Path(a.recovered_dir), Ledger(Path(a.ledger)), listing=listing, dry=a.dry_run)
    except (Stop, OSError, ValueError) as e:
        print(f"prune_rpc: STOPPED: {type(e).__name__}: {e}")
        return 2
    finally:
        held.close()


if __name__ == "__main__":
    sys.exit(main())
