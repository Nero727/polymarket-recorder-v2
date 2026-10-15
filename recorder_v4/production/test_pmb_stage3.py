"""Tests of pmb_stage3.py (DESIGN_PMB_STAGE3.md; QMS #124).  Offline: chunks compacted by pmb_ref, a simulated Drive
(a directory and its md5 listings) and a fake rclone copy.

Run: python -m pytest -q test_pmb_stage3.py
"""
import hashlib
import json
import shutil
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import pmb_ref as P  # noqa: E402
import pmb_stage3 as S  # noqa: E402
import test_pmb_ref as F  # noqa: E402  (fixtures: scenario, write_chunk, env, payload)

NOW = F.T0 + 30 * 3600                                               # 30 h after the chunk


def md5(p):
    return hashlib.md5(p.read_bytes()).hexdigest()


def drive_listing(root, drive, ns, out, skip=(), tamper=()):
    """Copy root/ns to drive/ns (files in uploads() for 'second', everything final for 'dev') and write the md5 list."""
    src = root / ns
    lines = []
    files = S.uploads(str(src), now=NOW) if ns == "second" else \
        [f"{p.parent.name}/{p.name}" for p in src.glob("session_*/*") if p.name.endswith((".jsonl.gz", ".manifest.json"))]
    for rel in files:
        if rel in skip:
            continue
        dst = drive / ns / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(src / rel, dst)
        if rel in tamper:
            dst.write_bytes(dst.read_bytes() + b"x")
        lines.append(f"{md5(dst)}  {rel}")
    out.write_text("\n".join(lines) + "\n")
    return out


def world(tmp_path, **drive_kw):
    root = tmp_path / "raw"
    src = F.scenario(root)
    s = P.compact(str(root), emit=lambda x: None)
    assert s["done"] == 1
    drive = tmp_path / "drive"
    sec = drive_listing(root, drive, "second", tmp_path / "second.md5", **drive_kw.get("second", {}))
    dev = drive_listing(root, drive, "dev", tmp_path / "dev.md5", **drive_kw.get("dev", {}))
    return root, src, drive, sec, dev


def rebuild_result(tmp_path, result="pass", at=NOW - 3600, name="20261016T021500Z"):
    d = tmp_path / "rebuild"
    d.mkdir(exist_ok=True)
    (d / f"remote_rebuild_{name}.json").write_text(json.dumps({"result": result, "at": at, "stamp": name}))
    return d


def do_prune(tmp_path, root, sec, dev, rdir, delete=True, now=NOW):
    out = []
    s = S.prune(str(root / "second"), str(sec), str(dev), str(rdir), str(tmp_path / "ledger.jsonl"),
                delete=delete, now=now, emit=out.append)
    return s, [json.loads(x) for x in out]


def test_uploads_lists_the_reference_pair_and_source_manifest_never_the_full_chunk(tmp_path):
    root, src, *_ = world(tmp_path)
    up = S.uploads(str(root / "second"), now=NOW)
    sess = src.parent.name
    stem = src.name[:-len(".jsonl.gz")]
    assert up == sorted([f"{sess}/{stem}.manifest.json", f"{sess}/{stem}.ref.gz", f"{sess}/{stem}.ref.manifest.json"])


def test_an_uncompacted_chunk_is_uploaded_in_full_after_36_hours(tmp_path):
    root = tmp_path / "raw"
    src = F.scenario(root)                                           # never compacted
    sess, stem = src.parent.name, src.name[:-len(".jsonl.gz")]
    assert S.uploads(str(root / "second"), now=F.T0 + 3600) == [f"{sess}/{stem}.manifest.json"]
    assert f"{sess}/{src.name}" in S.uploads(str(root / "second"), now=F.T0 + 37 * 3600)


def test_a_verified_chunk_is_deleted_with_the_ledger_intent_written_first(tmp_path):
    import os
    root, src, drive, sec, dev = world(tmp_path)
    for p in src.parent.glob("*.ref.*"):
        os.utime(p, (NOW - 3600, NOW - 3600))                        # compacted an hour before this run
    s, rows = do_prune(tmp_path, root, sec, dev, rebuild_result(tmp_path))
    assert s["deleted"] == 1 and not src.exists() and not src.with_name(src.name.replace(".jsonl.gz", ".manifest.json")).exists()
    led = [json.loads(x) for x in (tmp_path / "ledger.jsonl").read_text().splitlines()]
    assert [e["action"] for e in led] == ["intent_delete", "deleted", "intent_delete", "deleted"]
    assert led[0]["file"].endswith(src.name) and led[0]["raw_sha256"]
    ref = src.with_name(src.name.replace(".jsonl.gz", ".ref.gz"))
    assert ref.exists()                                              # the reference pair stays for 24 h
    s, rows = do_prune(tmp_path, root, sec, dev, rebuild_result(tmp_path, at=NOW + 24 * 3600, name="later"),
                       now=NOW + 24 * 3600)
    assert s["refs_deleted"] == 1 and not ref.exists()


def test_dry_run_deletes_nothing(tmp_path):
    root, src, drive, sec, dev = world(tmp_path)
    s, rows = do_prune(tmp_path, root, sec, dev, rebuild_result(tmp_path), delete=False)
    assert s["would_delete"] == 1 and src.exists() and not (tmp_path / "ledger.jsonl").exists()


def test_each_condition_alone_blocks_deletion(tmp_path):
    for i, kw in enumerate(({"second": {"skip": ("REF",)}}, {"second": {"tamper": ("REFMAN",)}},
                            {"second": {"skip": ("SRCMAN",)}}, {"dev": {"tamper": ("WIT",)}})):
        t = tmp_path / f"c{i}"
        t.mkdir()
        root = t / "raw"
        src = F.scenario(root)
        P.compact(str(root), emit=lambda x: None)
        sess, stem = src.parent.name, src.name[:-len(".jsonl.gz")]
        wit = next((root / "dev" / "session_M1").glob("pm_*.jsonl.gz"))
        names = {"REF": f"{sess}/{stem}.ref.gz", "REFMAN": f"{sess}/{stem}.ref.manifest.json",
                 "SRCMAN": f"{sess}/{stem}.manifest.json", "WIT": f"session_M1/{wit.name}"}
        real = {ns: {k: tuple(names[x] for x in v) for k, v in d.items()} for ns, d in kw.items()}
        sec = drive_listing(root, t / "drive", "second", t / "second.md5", **real.get("second", {}))
        dev = drive_listing(root, t / "drive", "dev", t / "dev.md5", **real.get("dev", {}))
        s, rows = do_prune(t, root, sec, dev, rebuild_result(t))
        assert s["deleted"] == 0 and src.exists(), kw


def test_the_latest_remote_rebuild_must_pass_and_be_fresh(tmp_path):
    root, src, drive, sec, dev = world(tmp_path)
    rdir = rebuild_result(tmp_path, "pass", name="20261015T021500Z")
    rebuild_result(tmp_path, "failed", name="20261016T021500Z")       # a later failure vetoes an older pass
    s, rows = do_prune(tmp_path, root, sec, dev, rdir)
    assert s["deleted"] == 0 and src.exists() and s["latest_remote_rebuild"]["result"] == "failed"
    shutil.rmtree(rdir)
    s, rows = do_prune(tmp_path, root, sec, dev, rebuild_result(tmp_path, "pass", at=NOW - 49 * 3600))
    assert s["deleted"] == 0 and src.exists()                        # older than 48 h


def test_an_interrupted_deletion_completes_only_from_the_ledger(tmp_path):
    root, src, drive, sec, dev = world(tmp_path)
    man = src.with_name(src.name.replace(".jsonl.gz", ".manifest.json"))
    src.unlink()                                                     # gone without a ledger intent
    s, rows = do_prune(tmp_path, root, sec, dev, rebuild_result(tmp_path))
    assert man.exists() and any(r.get("why") == "gz missing without a ledger intent" for r in rows)
    S.Ledger(tmp_path / "ledger.jsonl").write({"action": "intent_delete", "file": f"{src.parent.name}/{src.name}"})
    s, rows = do_prune(tmp_path, root, sec, dev, rebuild_result(tmp_path))
    assert not man.exists()


def test_a_fallback_chunk_on_drive_is_removed_after_its_retention(tmp_path):
    root = tmp_path / "raw"
    src = F.scenario(root)                                           # never compacted: full upload
    sec = drive_listing(root, tmp_path / "drive", "second", tmp_path / "second.md5")
    late = F.T0 + 37 * 3600
    sec = tmp_path / "second.md5"
    files = S.uploads(str(root / "second"), now=late)
    sec.write_text("\n".join(f"{md5(root / 'second' / r)}  {r}" for r in files) + "\n")
    dev = drive_listing(root, tmp_path / "drive", "dev", tmp_path / "dev.md5")
    s, rows = do_prune(tmp_path, root, sec, dev, rebuild_result(tmp_path, at=late), now=late)
    assert src.exists()                                              # not yet 60 h after the chunk
    s, rows = do_prune(tmp_path, root, sec, dev, rebuild_result(tmp_path, at=F.T0 + 61 * 3600, name="x2"),
                       now=F.T0 + 61 * 3600)
    assert s["fallback_deleted"] == 1 and not src.exists()


def fake_copy(drive):
    def copy(remote, files, dest, max_bytes, timeout):
        ns = remote.rsplit("/", 1)[-1]
        total = 0
        for rel in files:
            s = drive / ns / rel
            total += s.stat().st_size
            if total > max_bytes:
                raise subprocess.CalledProcessError(8, "rclone", "max transfer limit reached")
            d = dest / rel
            d.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(s, d)
    return copy


def test_remote_rebuild_from_drive_alone(tmp_path):
    root, src, drive, sec, dev = world(tmp_path)
    shutil.rmtree(root)                                              # nothing local: Drive must suffice
    r = S.remote_rebuild(str(tmp_path / "unused"), str(tmp_path / "res"), str(sec), str(dev), "drive:x",
                         now=F.T0 + 3600, copy=fake_copy(drive), free=lambda p: 20 * 10 ** 9)
    assert r["result"] == "pass" and r["rebuild"]["raw_lines"] > 0
    assert list((tmp_path / "res").glob("remote_rebuild_*.json")) and not list((tmp_path / "res").glob(".scratch*"))


def test_remote_rebuild_fails_or_aborts_safely(tmp_path):
    root, src, drive, sec, dev = world(tmp_path)
    wit = next((drive / "dev" / "session_M1").glob("pm_*.jsonl.gz"))
    good = wit.read_bytes()
    bad = bytearray(good)
    bad[len(bad) // 2] ^= 0xFF
    wit.write_bytes(bytes(bad))                                      # Drive copy damaged
    r = S.remote_rebuild("x", str(tmp_path / "r1"), str(sec), str(dev), "drive:x", now=F.T0 + 3600,
                         copy=fake_copy(drive), free=lambda p: 20 * 10 ** 9)
    assert r["result"] == "failed" and "witness" in r["why"]
    wit.write_bytes(good)
    r = S.remote_rebuild("x", str(tmp_path / "r2"), str(sec), str(dev), "drive:x", now=F.T0 + 3600,
                         copy=fake_copy(drive), free=lambda p: 6 * 10 ** 9)       # below reserve + headroom
    assert r["result"] == "aborted" and not list((tmp_path / "r2").glob(".scratch*"))

    def boom(*a, **k):
        raise subprocess.TimeoutExpired("rclone", 1)
    r = S.remote_rebuild("x", str(tmp_path / "r3"), str(sec), str(dev), "drive:x", now=F.T0 + 3600, copy=boom,
                         free=lambda p: 20 * 10 ** 9)
    assert r["result"] == "aborted" and not list((tmp_path / "r3").glob(".scratch*"))
