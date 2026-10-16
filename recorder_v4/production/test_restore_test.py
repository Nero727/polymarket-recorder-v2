"""Tests of restore_test.py (DESIGN_RESTORE.md revision 1; QMS #127r1).  Offline: a raw tree with interleaved ordinals,
a backup chunk compacted by pmb_ref, day seals by rv4_seal, a simulated Drive (a directory) with an lsjson and an
rclone-copy stand-in.

Run: python -m pytest -q test_restore_test.py
"""
import gzip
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
import restore_test as R  # noqa: E402
import rv4_seal  # noqa: E402
import test_pmb_ref as F  # noqa: E402  (env, payload, SLUG, T0)
import pytest  # noqa: E402


@pytest.fixture(autouse=True)
def roomy_disk(monkeypatch):
    """The fixtures compact with pmb_ref, which admits a run only with enough free space on the host; the tests must
    not depend on the workstation's disk."""
    monkeypatch.setattr(P, "free_bytes", lambda p: 10 ** 13)

M1, A1, C0, B0 = "1792070000_aaaa0001", "1792085000_bbbb0002", "1792050000_cccc0003", "1792000000_dddd0004"
N = 40                                                              # pm / pmb messages in hour 14


def chunk(root, ns, sid, stream, hour, part, lines):
    d = root / ns / f"session_{sid}"
    d.mkdir(parents=True, exist_ok=True)
    stem = f"{stream}_{sid}_{hour}_{part:03d}"
    raw = "".join(lines).encode("utf-8")
    gz = gzip.compress(raw, mtime=0)
    (d / f"{stem}.jsonl.gz").write_bytes(gz)
    envs = [json.loads(x) for x in lines]
    (d / f"{stem}.manifest.json").write_text(json.dumps({
        "envelope": "raw1", "session": sid, "namespace": ns, "stream": stream, "hour": hour, "part": part,
        "lines_written": len(lines), "first_ordinal": envs[0]["o"], "last_ordinal": envs[-1]["o"],
        "first_recv_wall": min(e["t"] for e in envs), "last_recv_wall": max(e["t"] for e in envs), "status": "complete",
        "gz": f"{stem}.jsonl.gz", "gz_bytes": len(gz), "gz_sha256": hashlib.sha256(gz).hexdigest(),
        "raw_sha256": hashlib.sha256(raw).hexdigest(), "raw_bytes": len(raw), "raw_lines": len(lines),
        "part_kept": False}))
    return d / f"{stem}.jsonl.gz"


def plain(st, sid, ords, dt0):
    return [F.env(st, st.upper(), sid, o, dt0 + i, p="{}") for i, o in enumerate(ords)]


def final(root, ns, sid, written, n_chunks):
    (root / ns / f"session_{sid}" / "session_manifest.json").write_text(json.dumps({
        "clean": True, "recovered": [], "cleanup_errors": {}, "final_sink_status": {
            "state": "closed", "ordinal": sum(written.values()), "durable_ordinal": sum(written.values()),
            "chunks_finalised": n_chunks, "written": written, "dropped": {}, "unwritten": {},
            "rejected_after_close": {}, "failures": {},
            "accounting": {s: {"in": v, "out": v, "closes": True} for s, v in written.items()}}}))


def world(tmp_path, dup=False):
    """dev: M1 (open, 15th 14:00 + 16th 00:00; pm odd / spot even ordinals), C0 (closed in the 15th 12:00), B0 (closed,
    began on the 14th); second: A1 (open; pmb odd / ctrl even, 16th 00:00 ctrl).  pmb compacted against M1's pm."""
    root = tmp_path / "raw"
    pm = [F.env("pm", "PM:" + F.SLUG, M1, 2 * j + 1, j * 0.5, p=F.payload(j)) for j in range(N)]
    spot = plain("spot", M1, [2 * j + 2 if not (dup and j == 3) else 7 for j in range(N)], 0.25)
    chunk(root, "dev", M1, "pm", "2026101514", 1, pm)
    chunk(root, "dev", M1, "spot", "2026101514", 1, spot)
    chunk(root, "dev", M1, "pm", "2026101600", 1, plain("pm", M1, [2 * N + 1, 2 * N + 3], 36000))
    chunk(root, "dev", M1, "spot", "2026101600", 1, plain("spot", M1, [2 * N + 2, 2 * N + 4], 36000))
    pmb = [F.env("pmb", "PMB:" + F.SLUG, A1, 2 * j + 1, j * 0.5 + 0.05, p=F.payload(j)) for j in range(N)]
    chunk(root, "second", A1, "pmb", "2026101514", 1, pmb)
    chunk(root, "second", A1, "ctrl", "2026101514", 1, plain("ctrl", A1, [2 * j + 2 for j in range(N)], 0.3))
    chunk(root, "second", A1, "ctrl", "2026101600", 1, plain("ctrl", A1, [2 * N + 1, 2 * N + 2, 2 * N + 3], 36000))
    chunk(root, "dev", C0, "spot", "2026101512", 1, plain("spot", C0, [1, 3, 5], -7000))
    chunk(root, "dev", C0, "ctrl", "2026101512", 1, plain("ctrl", C0, [2, 4, 6], -7000))
    final(root, "dev", C0, {"spot": 3, "ctrl": 3}, 2)
    chunk(root, "dev", B0, "spot", "2026101423", 1, plain("spot", B0, [1, 3], -60000))
    chunk(root, "dev", B0, "ctrl", "2026101423", 1, plain("ctrl", B0, [2, 4], -60000))
    chunk(root, "dev", B0, "spot", "2026101500", 1, plain("spot", B0, [5, 7], -50000))
    chunk(root, "dev", B0, "ctrl", "2026101500", 1, plain("ctrl", B0, [6, 8], -50000))
    final(root, "dev", B0, {"spot": 4, "ctrl": 4}, 4)
    assert P.compact(str(root), emit=lambda x: None)["done"] == 1
    seals = tmp_path / "seals"
    for day in ("20261015", "20261016"):
        for ns in ("dev", "second"):
            r = rv4_seal.seal(str(root), ns, day, str(seals))
            assert r["status"] == "complete" or dup, (ns, day, r["sessions"])
    drive = tmp_path / "drive"
    for ns in ("dev", "second"):
        up = set(S.uploads(str(root / ns), now=F.T0 + 3600)) if ns == "second" else set()
        for p in sorted((root / ns).glob("session_*/*")):
            rel = f"{p.parent.name}/{p.name}"
            if (p.name.endswith((".jsonl.gz", ".manifest.json")) and not p.name.startswith("pmb_")
                    and p.name != "session_manifest.json") or rel in up:
                (drive / ns / rel).parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(p, drive / ns / rel)
            if p.name == "session_manifest.json":
                (drive / ns / "state" / "20261016").mkdir(parents=True, exist_ok=True)
                shutil.copyfile(p, drive / ns / "state" / "20261016" / f"{p.parent.name}.session_manifest.json")
        for s in sorted((seals / ns).glob("*.json")):
            (drive / ns / "seal").mkdir(parents=True, exist_ok=True)
            shutil.copyfile(s, drive / ns / "seal" / s.name)
    return root, drive


def lsjson(path):
    p = Path(path)
    if not p.is_dir():
        return None
    return [{"Name": c.name, "Size": c.stat().st_size if c.is_file() else -1, "IsDir": c.is_dir(),
             "Hashes": {"md5": hashlib.md5(c.read_bytes()).hexdigest()} if c.is_file() else {}}
            for c in sorted(p.iterdir())]


def copier(calls):
    def copy(remote, files, dest, max_bytes, timeout_s):
        calls.append(list(files))
        total = 0
        for rel in files:
            total += (Path(remote) / rel).stat().st_size
            if total > max_bytes:
                raise subprocess.CalledProcessError(8, "rclone copy (max transfer reached)")
            (dest / rel).parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(Path(remote) / rel, dest / rel)
    return copy


def restore(tmp_path, drive, scope, name="r", calls=None, results_dir=None):
    scratch = tmp_path / f"scratch_{name}"
    scratch.mkdir()
    calls = [] if calls is None else calls
    r = R.worker(scope, scratch, tmp_path / f"{name}.json", "inv", str(drive), lsjson=lsjson, copy=copier(calls),
                 results_dir=results_dir)
    assert json.loads((tmp_path / f"{name}.json").read_text())["result"] == r["result"]
    return r


def test_a_sealed_day_restores_from_drive_with_the_reference_pair(tmp_path):
    root, drive = world(tmp_path)
    assert not list((drive / "second").glob("session_*/pmb_*.jsonl.gz"))           # only the reference pair is on Drive
    res_dir = tmp_path / "results"
    r = restore(tmp_path, drive, "day:20261015", results_dir=res_dir)
    assert r["result"] == "pending_dependency" and not r["failures"]                # B0 needs its session restore
    assert r["dependency_evidence"] == {f"dev/{B0}": None}
    s = restore(tmp_path, drive, f"session:dev/{B0}", name="s")
    res_dir.mkdir()
    (res_dir / f"restore_session_dev_{B0}_x.json").write_text(json.dumps({**s, "supervised_at": 1.0}))   # as published
    r = restore(tmp_path, drive, "day:20261015", name="r2", results_dir=res_dir)
    assert r["result"] == "pass", r["failures"]
    assert r["dependency_evidence"] == {f"dev/{B0}": f"restore_session_dev_{B0}_x.json"}
    assert r["pmb"] == {"reference_pairs": 1, "full_chunks": 0} and r["witnesses_verified"] == 1
    assert r["sessions"][f"dev/{M1}"] == {"range": [1, 2 * N], "ordinals_seen": 2 * N, "duplicates": 0, "outside": 0,
                                         "streams": {"pm": N, "spot": N}}
    assert r["sessions"][f"second/{A1}"]["streams"] == {"pmb": N, "ctrl": N}
    b = r["boundaries"]
    assert b[f"dev/{M1}"]["end"] == "next seal" and b[f"dev/{C0}"]["end"] == "session end (final ordinal)"
    assert b[f"dev/{B0}"]["start"] == "closed_session_anchor" and r["closed_session_dependencies"] == [f"dev/{B0}"]
    assert not list((tmp_path / "scratch_r2").rglob("*.jsonl.gz"))                   # dropped once checked
    (res_dir / f"restore_session_dev_{B0}_x.json").write_text(json.dumps({**s, "result": "failed", "supervised_at": 1}))
    assert restore(tmp_path, drive, "day:20261015", name="r3", results_dir=res_dir)["result"] == "pending_dependency"
    r = restore(tmp_path, drive, "day:20261015/second", name="r4")                   # one namespace: no dependency
    assert r["result"] == "pass" and set(r["sessions"]) == {f"second/{A1}"}


def test_a_closed_session_restores_against_its_final_manifest(tmp_path):
    root, drive = world(tmp_path)
    r = restore(tmp_path, drive, f"session:dev/{B0}")
    assert r["result"] == "pass", r["failures"]
    assert r["anchor"]["ordinal"] == 8 and r["chunks_verified"] == 4 and r["sessions"][f"dev/{B0}"]["ordinals_seen"] == 8
    (drive / "dev" / f"session_{B0}" / f"ctrl_{B0}_2026101423_001.jsonl.gz").unlink()
    (drive / "dev" / f"session_{B0}" / f"ctrl_{B0}_2026101423_001.manifest.json").unlink()
    r = restore(tmp_path, drive, f"session:dev/{B0}", name="r2")
    assert r["result"] == "failed"
    assert any("3 chunk manifests on Drive, the anchor says 4" in f for f in r["failures"])
    assert any("missing, first [2, 4]" in f for f in r["failures"])


def test_a_duplicate_ordinal_fails_even_when_the_seal_closes(tmp_path):
    root, drive = world(tmp_path, dup=True)                                          # spot repeats 7, misses 8
    r = restore(tmp_path, drive, "day:20261015")
    assert r["result"] == "failed"
    assert any("duplicate" in f for f in r["failures"]) and any("first [8]" in f for f in r["failures"])


def test_without_the_next_seal_an_open_session_is_aborted_before_any_download(tmp_path):
    root, drive = world(tmp_path)
    (drive / "dev" / "seal" / "20261016.json").unlink()
    calls = []
    r = restore(tmp_path, drive, "day:20261015", calls=calls)
    assert r["result"] == "aborted" and "next day's seal" in r["why"]
    assert not any(f.endswith(".jsonl.gz") for c in calls for f in c)


def test_backup_representations_reference_pair_fallback_or_neither(tmp_path):
    root, drive = world(tmp_path)
    sd = drive / "second" / f"session_{A1}"
    stem = f"pmb_{A1}_2026101514_001"
    shutil.copyfile(root / "second" / f"session_{A1}" / f"{stem}.jsonl.gz", sd / f"{stem}.jsonl.gz")
    (sd / f"{stem}.ref.gz").unlink()
    r = restore(tmp_path, drive, "day:20261015/second")
    assert r["result"] == "pass" and r["pmb"] == {"reference_pairs": 0, "full_chunks": 1}
    (sd / f"{stem}.jsonl.gz").unlink()
    r = restore(tmp_path, drive, "day:20261015/second", name="r2")
    assert r["result"] == "failed" and any("neither its reference pair nor the full chunk" in f for f in r["failures"])


def test_damaged_drive_objects_fail(tmp_path):
    root, drive = world(tmp_path)
    w = drive / "dev" / f"session_{M1}" / f"pm_{M1}_2026101514_001.jsonl.gz"
    w.write_bytes(w.read_bytes()[:-1] + bytes([w.read_bytes()[-1] ^ 1]))
    r = restore(tmp_path, drive, "day:20261015")
    assert r["result"] == "failed"
    assert any("pm_" in f and "sha256 differ" in f for f in r["failures"])          # the plain chunk
    assert any("witness" in f for f in r["failures"])                                # and as the backup's witness
    root, drive = world(tmp_path / "b")
    m = drive / "dev" / f"session_{M1}" / f"spot_{M1}_2026101514_001.manifest.json"
    d = json.loads(m.read_text())
    m.write_text(json.dumps({**d, "raw_lines": d["raw_lines"] + 1}))
    r = restore(tmp_path / "b", drive, "day:20261015")
    assert r["result"] == "failed" and any("differs from the sealed identity" in f for f in r["failures"])


def test_the_canary_chunk_is_rebuilt_from_its_reference_pair(tmp_path):
    root, drive = world(tmp_path)
    scope = f"chunk:second/session_{A1}/pmb_{A1}_2026101514_001.jsonl.gz"
    r = restore(tmp_path, drive, scope)
    assert r["result"] == "pass" and r["pmb"]["reference_pairs"] == 1
    assert r["sessions"][f"second/{A1}"]["ordinals_seen"] == N
    (drive / "second" / f"session_{A1}" / f"pmb_{A1}_2026101514_001.ref.gz").unlink()
    assert restore(tmp_path, drive, scope, name="r2")["result"] == "failed"


def test_budget_and_transfer_problems_abort(tmp_path, monkeypatch):
    root, drive = world(tmp_path)
    monkeypatch.setattr(R, "SCRATCH_MAX_B", 50_000)
    r = restore(tmp_path, drive, "day:20261015")
    assert r["result"] == "aborted" and "scratch budget" in r["why"]
    monkeypatch.setattr(R, "SCRATCH_MAX_B", 400_000_000)
    monkeypatch.setattr(R, "SLACK_B", 0)
    monkeypatch.setattr(R.Drive, "size", lambda self, ns, rel: 1)                    # Drive under-reports: cut off
    r = restore(tmp_path, drive, "day:20261015", name="r2")
    assert r["result"] == "aborted" and "rclone copy" in r["why"]


def test_scopes_are_validated_and_the_supervisor_publishes_one_result(tmp_path):
    assert R.parse_scope("day:20261015/second") == ("day", "20261015", "second")
    for bad in ("day:2026101", "day:20261015/other", "session:dev/../x", "chunk:second/session_1_a/pm_x.jsonl.gz",
                "everything"):
        try:
            R.parse_scope(bad)
            raise AssertionError(bad)
        except ValueError:
            pass

    def launcher(unit, argv):                                       # the real worker, without a cap or rclone
        return subprocess.Popen([sys.executable, "-I", str(HERE / "restore_test.py")] + argv,
                                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    r, path = R.supervise("day:20261015", str(tmp_path / "out"), str(tmp_path / "nodrive"), launcher=launcher,
                          kill=lambda u, p: True, alive=lambda u, p: p.poll() is None, reset=lambda u: None,
                          free=lambda p: 20 * 10 ** 9, poll_s=0.05)
    assert path.name.startswith("restore_day_20261015_") and r["result"] in ("aborted", "failed")
    assert json.loads(path.read_text())["invocation"] == r["invocation"]
    assert not list((tmp_path / "out").glob(".scratch_*"))
