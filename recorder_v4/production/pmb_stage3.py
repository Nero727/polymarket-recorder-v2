"""pmb_stage3.py -- rev 7 stage 3: upload the compacted Polymarket backup, delete the full backup chunks
(DESIGN_PMB_STAGE3.md; QMS #124 APPROVE WITH CHANGES, S3-R1).

Subcommands (namespace NS_DIR = /srv/rv4prod/raw/second):
  uploads NS_DIR             print the backup files the nightly sync uploads, relative to NS_DIR: every complete
                             source manifest (pmb_*.manifest.json); the reference pair (body and manifest) of every
                             complete pair; the full chunk of a source without a complete pair 36 h after its end
                             (fallback).  Never a full chunk otherwise.
  remote-rebuild NS_DIR OUT --drive-md5-second F --drive-md5-dev F --remote REMOTE
                             (ubuntu; rclone)  choose one reference pair on Drive whose source hour lies in the last
                             48 h (lowest sha256 of its name), download it, its source manifest and every witness into
                             a scratch directory, check each file against the recorded sizes and hashes, rebuild it
                             with pmb_ref.rebuild and compare with the source raw_sha256 / raw_lines.  Bounded
                             (S3-R1): the download is admitted only when free space >= RESERVE_B + HEADROOM_B + the
                             declared bytes, capped with rclone --max-transfer, and limited to DOWNLOAD_MAX_S; the
                             rebuild runs under a time and disk guard (REBUILD_MAX_S, the reserve); memory and CPU by
                             the wrapper's scope.  Any limit -> result "aborted" (not a pass); the scratch directory
                             is always removed; nothing is deleted.  Writes OUT/remote_rebuild_<stamp>.json once.
  prune NS_DIR --drive-md5-second F --drive-md5-dev F --rebuild-dir D --ledger L [--delete]
                             (capture user)  delete a full chunk X only when (1) its local reference pair is complete
                             and names X's gz_sha256 and raw_sha256, (2) Drive holds the reference body, the reference
                             manifest and X's source manifest md5-equal to the local files, (3) every witness is on
                             Drive with the md5 recorded at compaction, (4) the LATEST remote-rebuild result in D
                             passed and is at most 48 h old (a later failed or aborted result vetoes).  Order: a ledger
                             intent line (fsynced) BEFORE each unlink, then the unlink, then a done line.  A source
                             manifest without its gz is deleted only if the ledger holds the gz intent and (2) still
                             holds; else kept and reported.  Fallback chunks (full chunk on Drive md5-equal, with its
                             manifest) and local reference pairs whose source is deleted are removed after 24 h when
                             Drive holds them md5-equal.  Without --delete nothing is deleted (dry run).
Prints one JSON line per action and a summary.  Exit 0 = no failure.
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path
from typing import Callable, Optional

sys.path.insert(0, "/usr/local/lib/rv4prod")
sys.path.insert(0, str(Path(__file__).resolve().parent))
import pmb_ref  # noqa: E402

FALLBACK_AFTER_S = 36 * 3600
RETAIN_S = 24 * 3600
REBUILD_FRESH_S = 48 * 3600
RESERVE_B = 6_000_000_000
HEADROOM_B = 500_000_000
DOWNLOAD_MAX_S = 900
REBUILD_MAX_S = 900


def md5_file(p: Path) -> str:
    h = hashlib.md5()
    with open(p, "rb") as fh:
        for b in iter(lambda: fh.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as fh:
        for b in iter(lambda: fh.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def read_md5_list(path: Optional[str]) -> dict:
    """rclone md5sum output -> {relative path: md5}."""
    out = {}
    if not path:
        return out
    for ln in open(path, encoding="utf-8"):
        ln = ln.rstrip("\n")
        if len(ln) > 34 and ln[32:34] == "  ":
            out[ln[34:]] = ln[:32]
    return out


def sources(ns: Path) -> list:
    """(session dir, source manifest dict) of every complete pmb source manifest present."""
    out = []
    for sd in pmb_ref.sessions(ns):
        for m in pmb_ref.chunk_manifests(sd, "pmb"):
            out.append((sd, m))
    return out


def ref_state(sd: Path, m: dict) -> tuple[Optional[dict], bool]:
    """(reference manifest, complete): complete = both files, body bytes and sha256 as recorded, rebuild verified,
    and the reference names this source's gz_sha256 and raw_sha256."""
    body, man = pmb_ref.ref_paths(m)
    try:
        rm = json.load(open(man))
    except (OSError, ValueError):
        return None, False
    if not body.is_file():
        return rm, False
    src = rm.get("source") or {}
    ok = (bool((rm.get("rebuild") or {}).get("verified")) and src.get("gz_sha256") == m["gz_sha256"]
          and src.get("raw_sha256") == m["raw_sha256"] and body.stat().st_size == rm["ref"]["bytes"]
          and sha256_file(body) == rm["ref"]["sha256"])
    return rm, ok


def uploads(ns_dir: str, now: Optional[float] = None) -> list:
    now = time.time() if now is None else now
    ns = Path(ns_dir)
    out = []
    for sd, m in sources(ns):
        stem = m["gz"][:-len(".jsonl.gz")]
        out.append(f"{sd.name}/{stem}.manifest.json")
        rm, complete = ref_state(sd, m)
        if complete:
            body, man = pmb_ref.ref_paths(m)
            out += [f"{sd.name}/{body.name}", f"{sd.name}/{man.name}"]
        elif now - float(m["last_recv_wall"]) >= FALLBACK_AFTER_S and (sd / m["gz"]).is_file():
            out.append(f"{sd.name}/{m['gz']}")                  # fallback: the full chunk itself
    return sorted(set(out))


# --------------------------------------------------------------------------------------------- remote rebuild
def hour_of(name: str) -> Optional[str]:
    """YYYYMMDDHH of pmb_<session>_<hour>_<part>... (the session id may itself contain underscores)."""
    parts = name.split("_")
    h = parts[-2] if len(parts) >= 4 and parts[0] == "pmb" else ""
    return h if len(h) == 10 and h.isdigit() else None


def choose_pair(second_md5: dict, now: float) -> Optional[str]:
    lo = time.strftime("%Y%m%d%H", time.gmtime(now - REBUILD_FRESH_S))
    cands = [p for p in second_md5 if p.endswith(".ref.manifest.json") and (hour_of(p.split("/")[-1]) or "") >= lo
             and p[:-len(".ref.manifest.json")] + ".ref.gz" in second_md5]
    return min(cands, key=lambda p: hashlib.sha256(p.encode()).hexdigest()) if cands else None


def rclone_copy(remote: str, files: list, dest: Path, max_bytes: int, timeout_s: float) -> None:
    lst = dest / ".files"
    lst.write_text("\n".join(files) + "\n")
    subprocess.run(["rclone", "copy", remote, str(dest), "--files-from", str(lst), "--max-transfer",
                    str(max_bytes), "--transfers", "2", "-q"], check=True, timeout=timeout_s)
    lst.unlink()


def remote_rebuild(ns_dir: str, out_dir: str, second_md5_file: str, dev_md5_file: str, remote: str,
                   now: Optional[float] = None, copy: Callable = rclone_copy,
                   free: Callable[[Path], int] = lambda p: shutil.disk_usage(p).free) -> dict:
    now = time.time() if now is None else now
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    second_md5, dev_md5 = read_md5_list(second_md5_file), read_md5_list(dev_md5_file)
    stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime(now))
    res = {"tool": "pmb_stage3.py remote-rebuild", "at": now, "stamp": stamp, "result": None}
    scratch = out / f".scratch_{stamp}_{os.getpid()}"
    try:
        pick = choose_pair(second_md5, now)
        if pick is None:
            res.update(result="no_candidate")
            return res
        res["pair"] = pick
        sess = pick.split("/")[0]
        scratch.mkdir()
        # the reference manifest first (small), then the declared bytes of everything else
        copy(remote + "/second", [pick], scratch / "second", 10 * 2 ** 20, 120)
        rm_path = scratch / "second" / pick
        if md5_file(rm_path) != second_md5[pick]:
            res.update(result="failed", why="reference manifest differs from the Drive listing")
            return res
        rm = json.load(open(rm_path))
        body_rel = f"{sess}/{rm['ref']['name']}"
        src_rel = f"{sess}/{rm['source']['gz'][:-len('.jsonl.gz')]}.manifest.json"
        wits = [f"{w['session']}/{w['gz']}" for w in rm["witnesses"]]
        declared = rm["ref"]["bytes"] + sum(w["gz_bytes"] for w in rm["witnesses"]) + 2 ** 20
        res["declared_bytes"] = declared
        if free(out) < RESERVE_B + HEADROOM_B + declared:
            res.update(result="aborted", why="free space below reserve + headroom + declared bytes")
            return res
        t0 = time.monotonic()
        copy(remote + "/second", [body_rel, src_rel], scratch / "second", rm["ref"]["bytes"] + 2 ** 20, DOWNLOAD_MAX_S)
        copy(remote + "/dev", wits, scratch / "dev", declared, max(1.0, DOWNLOAD_MAX_S - (time.monotonic() - t0)))
        body = scratch / "second" / body_rel
        if body.stat().st_size != rm["ref"]["bytes"] or sha256_file(body) != rm["ref"]["sha256"]:
            res.update(result="failed", why="reference body differs from its manifest")
            return res
        src_m = json.load(open(scratch / "second" / src_rel))
        if src_m.get("raw_sha256") != rm["source"]["raw_sha256"] or src_m.get("gz_sha256") != rm["source"]["gz_sha256"]:
            res.update(result="failed", why="source manifest differs from the reference's source")
            return res
        wpaths = []
        for w in rm["witnesses"]:
            p = scratch / "dev" / w["session"] / w["gz"]
            if p.stat().st_size != w["gz_bytes"] or sha256_file(p) != w["gz_sha256"]:
                res.update(result="failed", why=f"witness {w['gz']} differs from its recorded identity")
                return res
            if dev_md5.get(f"{w['session']}/{w['gz']}") != w["md5"]:
                res.update(result="failed", why=f"witness {w['gz']} md5 on Drive differs from the recorded md5")
                return res
            wpaths.append(p)
        deadline = time.monotonic() + REBUILD_MAX_S

        def guard() -> None:
            if time.monotonic() > deadline:
                raise TimeoutError("rebuild time limit")
            if free(out) < RESERVE_B + HEADROOM_B:
                raise OSError("free space below the reserve during the rebuild")
        rb = pmb_ref.rebuild(body, rm["dictionary"], wpaths, tick=guard)
        ok = rb["raw_sha256"] == src_m["raw_sha256"] == rm["source"]["raw_sha256"] and \
            rb["raw_lines"] == src_m["raw_lines"] == rm["source"]["raw_lines"]
        res.update(result="pass" if ok else "failed", rebuild=rb, source_raw_sha256=src_m["raw_sha256"],
                   why=None if ok else "rebuild differs from the source")
        return res
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired, TimeoutError) as e:
        res.update(result="aborted", why=f"{type(e).__name__}: {str(e)[:200]}")
        return res
    except (OSError, ValueError, KeyError) as e:
        res.update(result="aborted" if "reserve" in str(e) else "failed", why=f"{type(e).__name__}: {str(e)[:200]}")
        return res
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
        p = out / f"remote_rebuild_{stamp}.json"
        tmp = out / f".{p.name}.tmp{os.getpid()}"
        tmp.write_text(json.dumps(res, indent=1))
        with open(tmp, "r+b") as fh:
            os.fsync(fh.fileno())
        if not p.exists():
            os.link(tmp, p)
        tmp.unlink()


def latest_rebuild(rebuild_dir: str) -> Optional[dict]:
    files = sorted(Path(rebuild_dir).glob("remote_rebuild_*.json"))
    if not files:
        return None
    try:
        return json.load(open(files[-1]))
    except (OSError, ValueError):
        return {"result": "unreadable", "file": files[-1].name}


# --------------------------------------------------------------------------------------------------------- prune
class Ledger:
    def __init__(self, path: Path) -> None:
        self.path = path

    def entries(self) -> list:
        if not self.path.exists():
            return []
        out = []
        for ln in open(self.path, encoding="utf-8"):
            try:
                out.append(json.loads(ln))
            except ValueError:
                pass
        return out

    def write(self, rec: dict) -> None:
        with open(self.path, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec, separators=(",", ":")) + "\n")
            fh.flush()
            os.fsync(fh.fileno())


def prune(ns_dir: str, second_md5_file: str, dev_md5_file: str, rebuild_dir: str, ledger_path: str,
          delete: bool = False, now: Optional[float] = None, emit: Callable[[str], None] = print) -> dict:
    now = time.time() if now is None else now
    ns = Path(ns_dir)
    second, dev = read_md5_list(second_md5_file), read_md5_list(dev_md5_file)
    led = Ledger(Path(ledger_path))
    intents = {e["file"] for e in led.entries() if e.get("action") == "intent_delete"}
    summary = {"deleted": 0, "would_delete": 0, "kept": 0, "fallback_deleted": 0, "refs_deleted": 0,
               "dry_run": not delete}
    lr = latest_rebuild(rebuild_dir)
    rebuild_ok = bool(lr) and lr.get("result") == "pass" and now - float(lr.get("at", 0)) <= REBUILD_FRESH_S
    summary["latest_remote_rebuild"] = {k: (lr or {}).get(k) for k in ("stamp", "result", "pair")}

    def on_drive(sd: Path, name: str, md5_list: dict = second) -> bool:
        p = sd / name
        return p.is_file() and md5_list.get(f"{sd.name}/{name}") == md5_file(p)

    def remove(sd: Path, name: str, why: str, extra: dict) -> bool:
        rec = {"file": f"{sd.name}/{name}", "why": why, **extra}
        if not delete:
            emit(json.dumps({"would_delete": rec["file"], "why": why}))
            return False
        led.write({"action": "intent_delete", "at": time.time(), **rec})      # BEFORE the unlink (QMS #124)
        (sd / name).unlink()
        led.write({"action": "deleted", "at": time.time(), "file": rec["file"]})
        emit(json.dumps({"deleted": rec["file"], "why": why}))
        return True

    for sd in pmb_ref.sessions(ns):
        names = set(os.listdir(sd))
        for n in sorted(names):
            if not (n.startswith("pmb_") and n.endswith(".manifest.json")) or ".ref." in n:
                continue
            stem = n[:-len(".manifest.json")]
            gz = stem + ".jsonl.gz"
            try:
                m = json.load(open(sd / n))
            except (OSError, ValueError):
                emit(json.dumps({"keep": f"{sd.name}/{n}", "why": "unreadable source manifest"}))
                summary["kept"] += 1
                continue
            m["_dir"] = str(sd)
            if gz not in names:                                # interrupted deletion: gz gone, manifest left
                if f"{sd.name}/{gz}" in intents and on_drive(sd, n):
                    remove(sd, n, "complete an interrupted deletion (ledger intent present)", {})
                else:
                    emit(json.dumps({"keep": f"{sd.name}/{n}", "why": "gz missing without a ledger intent"}))
                    summary["kept"] += 1
                continue
            age = now - float(m.get("last_recv_wall", now))
            rm, complete = ref_state(sd, m) if m.get("status") == "complete" else (None, False)
            if complete:
                body, man = pmb_ref.ref_paths(m)
                c2 = on_drive(sd, body.name) and on_drive(sd, man.name) and on_drive(sd, n)
                c3 = all(dev.get(f"{w['session']}/{w['gz']}") == w["md5"] for w in rm["witnesses"])
                if c2 and c3 and rebuild_ok:
                    extra = {"gz_sha256": m["gz_sha256"], "raw_sha256": m["raw_sha256"], "ref_sha256": rm["ref"]["sha256"]}
                    if remove(sd, gz, "reference pair and witnesses verified on Drive", extra):
                        remove(sd, n, "source manifest on Drive; its chunk deleted", {})
                        summary["deleted"] += 1
                    else:
                        summary["would_delete"] += 1
                else:
                    emit(json.dumps({"keep": f"{sd.name}/{gz}", "drive_refs": c2, "drive_witnesses": c3,
                                     "remote_rebuild_ok": rebuild_ok}))
                    summary["kept"] += 1
            elif age >= RETAIN_S + FALLBACK_AFTER_S and on_drive(sd, gz) and on_drive(sd, n):
                if remove(sd, gz, "fallback: the full chunk is on Drive", {"gz_sha256": m.get("gz_sha256")}):
                    remove(sd, n, "fallback: its manifest is on Drive", {})
                    summary["fallback_deleted"] += 1
                else:
                    summary["would_delete"] += 1
            else:
                summary["kept"] += 1
        names = set(os.listdir(sd))
        for n in sorted(names):                                # local reference pairs whose source is gone
            if not n.endswith(".ref.manifest.json"):
                continue
            stem = n[:-len(".ref.manifest.json")]
            if stem + ".manifest.json" in names or stem + ".jsonl.gz" in names:
                continue
            body = stem + ".ref.gz"
            if (now - (sd / n).stat().st_mtime >= RETAIN_S and body in names and on_drive(sd, n)
                    and on_drive(sd, body)):
                if remove(sd, body, "reference pair on Drive; source deleted", {}):
                    remove(sd, n, "reference pair on Drive; source deleted", {})
                    summary["refs_deleted"] += 1
    return summary


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["uploads", "remote-rebuild", "prune"])
    ap.add_argument("ns_dir")
    ap.add_argument("out", nargs="?")
    ap.add_argument("--drive-md5-second")
    ap.add_argument("--drive-md5-dev")
    ap.add_argument("--remote", default="drive:Recorder v4 raw")
    ap.add_argument("--rebuild-dir")
    ap.add_argument("--ledger")
    ap.add_argument("--delete", action="store_true")
    a = ap.parse_args()
    if a.cmd == "uploads":
        print("\n".join(uploads(a.ns_dir)))
        sys.exit(0)
    if a.cmd == "remote-rebuild":
        r = remote_rebuild(a.ns_dir, a.out, a.drive_md5_second, a.drive_md5_dev, a.remote)
        print(json.dumps({k: r.get(k) for k in ("stamp", "result", "pair", "why")}))
        sys.exit(0 if r["result"] in ("pass", "no_candidate") else 2)
    s = prune(a.ns_dir, a.drive_md5_second, a.drive_md5_dev, a.rebuild_dir, a.ledger, delete=a.delete)
    print(json.dumps(s))
    sys.exit(0)
