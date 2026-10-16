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
import pytest  # noqa: E402

NOW = F.T0 + 30 * 3600                                               # 30 h after the chunk


@pytest.fixture(autouse=True)
def roomy_disk(monkeypatch):
    """The fixtures compact with pmb_ref, which admits a run only with enough free space on the host; the tests must
    not depend on the workstation's disk (the supervisor tests pass their own `free`)."""
    monkeypatch.setattr(P, "free_bytes", lambda p: 10 ** 13)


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
    seal = tmp_path / "seals" / "20261015.json"                     # the chunk's day seal, published (QMS #128 R2)
    seal.parent.mkdir(exist_ok=True)
    seal.write_text('{"status": "complete"}')
    if not drive_kw.get("unsealed"):
        with open(sec, "a") as fh:
            fh.write(f"{md5(seal)}  seal/20261015.json\n")
    return root, src, drive, sec, dev


def rebuild_result(tmp_path, result="pass", at=NOW - 600, name="this_run"):
    """This run's supervised result file (the prune reads exactly this file)."""
    d = tmp_path / "rebuild"
    d.mkdir(exist_ok=True)
    p = d / f"remote_rebuild_{name}.json"
    p.write_text(json.dumps({"result": result, "at": at, "supervised_at": at, "invocation": name}))
    return p


def do_prune(tmp_path, root, sec, dev, rdir, delete=True, now=NOW):
    out = []
    s = S.prune(str(root / "second"), str(sec), str(dev), str(rdir), str(tmp_path / "ledger.jsonl"),
                delete=delete, now=now, emit=out.append, seals_dir=str(tmp_path / "seals"))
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


def test_the_canary_deletes_only_the_named_chunk_and_touches_nothing_else(tmp_path):
    root, src, drive, sec, dev = world(tmp_path)
    rel = f"{src.parent.name}/{src.name}"
    out = []
    s = S.prune(str(root / "second"), str(sec), str(dev), str(rebuild_result(tmp_path)), str(tmp_path / "ledger.jsonl"),
                delete=True, now=NOW, emit=out.append, canary=rel.replace("_001.", "_002."), seals_dir=str(tmp_path / "seals"))
    assert s["canary_found"] is False and s["deleted"] == 0 and src.exists()        # another name: nothing
    import os
    for p in src.parent.glob("*.ref.*"):
        os.utime(p, (NOW - 25 * 3600, NOW - 25 * 3600))              # a normal prune would also remove the pair now
    s = S.prune(str(root / "second"), str(sec), str(dev), str(rebuild_result(tmp_path)), str(tmp_path / "ledger.jsonl"),
                delete=True, now=NOW, emit=out.append, canary=rel, seals_dir=str(tmp_path / "seals"))
    assert s["canary_found"] is True and s["deleted"] == 1 and not src.exists()
    led = [json.loads(x)["action"] for x in (tmp_path / "ledger.jsonl").read_text().splitlines()]
    assert led == ["intent_delete", "deleted", "intent_delete", "deleted"]
    assert src.with_name(src.name.replace(".jsonl.gz", ".ref.gz")).exists()          # no reference-pair cleanup


def test_an_unpublished_or_changed_day_seal_blocks_deletion(tmp_path):
    root, src, drive, sec, dev = world(tmp_path / "a", unsealed=True)                 # seal not on Drive
    s, rows = do_prune(tmp_path / "a", root, sec, dev, rebuild_result(tmp_path / "a"))
    assert s["deleted"] == 0 and src.exists() and rows[-1]["day_sealed"] is False
    root, src, drive, sec, dev = world(tmp_path / "b")
    (tmp_path / "b" / "seals" / "20261015.json").write_text("{}")                    # local seal differs from Drive's
    s, rows = do_prune(tmp_path / "b", root, sec, dev, rebuild_result(tmp_path / "b"))
    assert s["deleted"] == 0 and src.exists()
    out = []
    s = S.prune(str(root / "second"), str(sec), str(dev), str(rebuild_result(tmp_path / "b", name="c")),
                str(tmp_path / "b" / "ledger.jsonl"), delete=True, now=NOW, emit=out.append)   # no --seals at all
    assert s["deleted"] == 0 and src.exists()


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


def test_only_this_runs_passing_rebuild_authorizes_deletion(tmp_path):
    root, src, drive, sec, dev = world(tmp_path)
    s, rows = do_prune(tmp_path, root, sec, dev, rebuild_result(tmp_path, "failed"))
    assert s["deleted"] == 0 and src.exists() and s["remote_rebuild"]["result"] == "failed"
    s, rows = do_prune(tmp_path, root, sec, dev, rebuild_result(tmp_path, "pass", at=NOW - 4 * 3600, name="old"))
    assert s["deleted"] == 0 and src.exists()                        # not this run's (older than 3 h)
    s, rows = do_prune(tmp_path, root, sec, dev, tmp_path / "missing.json")
    assert s["deleted"] == 0 and src.exists()                        # absent result
    s, rows = do_prune(tmp_path, root, sec, dev, None)
    assert s["deleted"] == 0 and src.exists()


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
    late = F.T0 + 37 * 3600
    sec = tmp_path / "second.md5"
    files = S.uploads(str(root / "second"), now=late)
    seal = tmp_path / "seals" / "20261015.json"                     # the day seal is published (QMS #128 R2)
    seal.parent.mkdir()
    seal.write_text("{}")
    sec.write_text("\n".join(f"{md5(root / 'second' / r)}  {r}" for r in files) + f"\n{md5(seal)}  seal/20261015.json\n")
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


def worker(tmp_path, sec, dev, drive, copy=None, name="w"):
    scratch = tmp_path / f"scratch_{name}"
    scratch.mkdir()
    res = tmp_path / f"result_{name}.json"
    r = S.remote_rebuild_worker(scratch, res, "inv-" + name, str(sec), str(dev), "drive:x", now=F.T0 + 3600,
                                copy=copy or fake_copy(drive))
    assert json.loads(res.read_text())["invocation"] == "inv-" + name
    return r


def test_the_worker_rebuilds_from_drive_alone(tmp_path):
    root, src, drive, sec, dev = world(tmp_path)
    shutil.rmtree(root)                                              # nothing local: Drive must suffice
    r = worker(tmp_path, sec, dev, drive)
    assert r["result"] == "pass" and r["rebuild"]["raw_lines"] > 0


def test_the_worker_fails_on_a_damaged_drive_copy_and_aborts_on_transfer_errors(tmp_path):
    root, src, drive, sec, dev = world(tmp_path)
    wit = next((drive / "dev" / "session_M1").glob("pm_*.jsonl.gz"))
    bad = bytearray(wit.read_bytes())
    bad[len(bad) // 2] ^= 0xFF
    wit.write_bytes(bytes(bad))
    r = worker(tmp_path, sec, dev, drive, name="a")
    assert r["result"] == "failed" and "witness" in r["why"]

    def boom(*a, **k):
        raise subprocess.TimeoutExpired("rclone", 1)
    r = worker(tmp_path, sec, dev, drive, copy=boom, name="b")
    assert r["result"] == "aborted"


def test_the_real_rclone_adapter_creates_its_destination_first(tmp_path, monkeypatch):
    seen = {}

    def run(cmd, check, timeout):
        dest, lst = Path(cmd[3]), Path(cmd[cmd.index("--files-from") + 1])
        seen.update(dest_exists=dest.is_dir(), files=lst.read_text().split(), list_outside=lst.parent != dest)
    monkeypatch.setattr(S.subprocess, "run", run)
    S.rclone_copy("drive:x/second", ["a/b.gz", "a/c.json"], tmp_path / "s" / "second", 10, 5)
    assert seen == {"dest_exists": True, "files": ["a/b.gz", "a/c.json"], "list_outside": True}
    assert not list((tmp_path / "s").glob(".files_*"))


def fake_launcher(script):
    """A worker stand-in in a real subprocess: script(scratch, result, invocation) -> python source."""
    def launch(unit, argv):
        a = dict(zip(argv[1::2], argv[2::2]))
        return subprocess.Popen([sys.executable, "-c", script(a["--scratch"], a["--result"], a["--invocation"])])
    return launch


def kill(unit, proc):
    proc.kill()
    return True


def alive(unit, proc):
    return proc.poll() is None


SUP = dict(kill=kill, alive=alive, reset=lambda unit: None, poll_s=0.05)


def supervise(tmp_path, script, **kw):
    out = tmp_path / "res"
    r, path = S.supervise_rebuild(str(out), "s.md5", "d.md5", "drive:x", launcher=fake_launcher(script),
                                  **{**SUP, **kw})
    assert path.exists() and json.loads(path.read_text())["invocation"] == r["invocation"]
    assert not list(out.glob(".scratch_*")) and not list(out.glob(".worker_*"))
    return r, path


def test_the_supervisor_publishes_the_workers_pass(tmp_path):
    def script(scratch, result, inv):
        return f"import json; open({result!r}, 'w').write(json.dumps({{'invocation': {inv!r}, 'result': 'pass'}}))"
    r, path = supervise(tmp_path, script, free=lambda p: 20 * 10 ** 9)
    assert r["result"] == "pass"


def test_a_worker_that_dies_without_a_result_is_aborted(tmp_path):
    r, _ = supervise(tmp_path, lambda s, res, inv: "import os; os._exit(9)", free=lambda p: 20 * 10 ** 9)
    assert r["result"] == "aborted" and "without a valid result" in r["why"]
    r, _ = supervise(tmp_path, lambda s, res, inv: f"open({res!r}, 'w').write('{{}}')", free=lambda p: 20 * 10 ** 9)
    assert r["result"] == "aborted"                                  # a result of another invocation is not accepted


def test_the_scratch_limit_the_deadline_and_the_reserve_kill_the_worker(tmp_path, monkeypatch):
    grow = lambda s, res, inv: (f"import time; f = open({s!r} + '/big', 'wb')\n"
                                "for i in range(200):\n    f.write(b'x' * 100000); f.flush(); time.sleep(0.01)\n"
                                "time.sleep(30)")
    monkeypatch.setattr(S, "SCRATCH_MAX_B", 1_000_000)
    r, _ = supervise(tmp_path / "a", grow, free=lambda p: 20 * 10 ** 9)
    assert r["result"] == "aborted" and "scratch" in r["why"]
    monkeypatch.setattr(S, "SCRATCH_MAX_B", 400_000_000)
    r, _ = supervise(tmp_path / "b", lambda s, res, inv: "import time; time.sleep(30)", free=lambda p: 20 * 10 ** 9,
                     total_max_s=0.5)
    assert r["result"] == "aborted" and "deadline" in r["why"]
    calls = []

    def free(p):
        calls.append(1)
        return 20 * 10 ** 9 if len(calls) == 1 else 1 * 10 ** 9      # admitted, then the disk fills
    r, _ = supervise(tmp_path / "c", lambda s, res, inv: "import time; time.sleep(30)", free=free)
    assert r["result"] == "aborted" and "reserve" in r["why"]


def test_admission_names_and_cleanup_failures(tmp_path, monkeypatch):
    launched = []

    def launch(unit, argv):
        launched.append(unit)
        raise AssertionError("must not launch")
    r, path = S.supervise_rebuild(str(tmp_path / "res"), "s", "d", "drive:x", launcher=launch,
                                  free=lambda p: 5 * 10 ** 9, **SUP)
    assert r["result"] == "aborted" and not launched and path.exists()
    script = lambda s, res, inv: f"import json; open({res!r}, 'w').write(json.dumps({{'invocation': {inv!r}, 'result': 'pass'}}))"
    monkeypatch.setattr(S.time, "strftime", lambda fmt, t=None: "20261016T021500Z")      # the same second
    r1, p1 = supervise(tmp_path / "n", script, free=lambda p: 20 * 10 ** 9)
    r2, p2 = supervise(tmp_path / "n", script, free=lambda p: 20 * 10 ** 9)
    assert p1 != p2 and r1["invocation"] != r2["invocation"] and r1["invocation"].startswith("20261016T021500Z_")
    monkeypatch.setattr(S.shutil, "rmtree", lambda p, onerror=None: onerror(None, str(p), (OSError, OSError("busy"), None)))
    r, path = S.supervise_rebuild(str(tmp_path / "f"), "s", "d", "drive:x", launcher=fake_launcher(script),
                                  free=lambda p: 20 * 10 ** 9, **SUP)
    assert r["result"] == "aborted" and any("cleanup" in e for e in r["errors"])


def test_a_worker_that_survives_the_kill_keeps_its_scratch_and_aborts(tmp_path):
    procs = []

    def launch(unit, argv):
        a = dict(zip(argv[1::2], argv[2::2]))
        p = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
        procs.append((p, a["--scratch"]))
        return p
    try:
        r, path = S.supervise_rebuild(str(tmp_path / "res"), "s", "d", "drive:x", launcher=launch,
                                      kill=lambda u, p: False, alive=lambda u, p: True, reset=lambda u: None,
                                      free=lambda p: 20 * 10 ** 9, poll_s=0.05, total_max_s=0.2, escalate_s=0.3)
        assert r["result"] == "aborted" and any("not confirmed empty" in e for e in r["errors"])
        assert any("kill not accepted" in e for e in r["errors"]) and Path(procs[0][1]).exists()   # kept, not removed
    finally:
        procs[0][0].kill()


def test_a_supervisor_error_kills_the_worker_cleans_up_and_publishes(tmp_path):
    calls = []

    def free(p):
        calls.append(1)
        if len(calls) > 1:
            raise RuntimeError("statvfs failed")
        return 20 * 10 ** 9
    r, path = supervise(tmp_path, lambda s, res, inv: "import time; time.sleep(30)", free=free)
    assert r["result"] == "aborted" and any("supervisor error" in e for e in r["errors"]) and path.exists()

    def bad_launch(unit, argv):
        raise OSError("sudo missing")
    r, path = S.supervise_rebuild(str(tmp_path / "l"), "s", "d", "drive:x", launcher=bad_launch,
                                  free=lambda p: 20 * 10 ** 9, **SUP)
    assert r["result"] == "aborted" and path.exists() and not list((tmp_path / "l").glob(".scratch_*"))


def test_a_malformed_worker_result_is_aborted(tmp_path):
    for body in ("[1, 2]", '"pass"', '{"invocation": "%s", "result": "yes"}'):
        r, _ = supervise(tmp_path / str(abs(hash(body))),
                         lambda s, res, inv, b=body: f"open({res!r}, 'w').write({(b % inv) if '%s' in b else b!r})",
                         free=lambda p: 20 * 10 ** 9)
        assert r["result"] == "aborted"


def test_the_prune_needs_a_supervised_result_of_this_run(tmp_path):
    root, src, drive, sec, dev = world(tmp_path)
    p = tmp_path / "plain.json"
    p.write_text(json.dumps({"result": "pass", "at": NOW}))                    # no supervisor fields
    s, rows = do_prune(tmp_path, root, sec, dev, p)
    assert s["deleted"] == 0 and src.exists()
    p.write_text(json.dumps({"result": "pass", "invocation": "x", "supervised_at": NOW + 3600}))   # in the future
    s, rows = do_prune(tmp_path, root, sec, dev, p)
    assert s["deleted"] == 0 and src.exists()


def test_a_non_string_why_and_a_failing_reset_still_publish(tmp_path, monkeypatch):
    script = lambda s, res, inv: (f"import json; open({res!r}, 'w').write(json.dumps({{'invocation': {inv!r}, "
                                  f"'result': 'pass', 'why': {{'odd': 1}}}}))")
    monkeypatch.setattr(S.shutil, "rmtree", lambda p, onerror=None: onerror(None, str(p), (OSError, OSError("busy"), None)))

    def bad_reset(unit):
        raise RuntimeError("systemctl gone")
    r, path = S.supervise_rebuild(str(tmp_path / "res"), "s", "d", "drive:x", launcher=fake_launcher(script),
                                  free=lambda p: 20 * 10 ** 9, **{**SUP, "reset": bad_reset})
    assert path.exists() and r["result"] == "aborted" and any("reset error" in e for e in r["errors"])
    assert isinstance(r["why"], str) and "odd" in r["why"]
