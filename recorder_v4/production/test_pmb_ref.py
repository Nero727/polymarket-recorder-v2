"""Tests of pmb_ref.py (rev 7 stage 2; QMS #120).  Offline fixtures shaped like the box's raw tree.

Run: python -m pytest -q test_pmb_ref.py
"""
import gzip
import hashlib
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import pmb_ref as P  # noqa: E402
import pytest  # noqa: E402


@pytest.fixture(autouse=True)
def roomy_disk(monkeypatch):
    """Compaction admits a run only with enough free space on the host; the tests must not depend on the
    workstation's disk (the low-disk tests set their own free_bytes in the test body, which overrides this)."""
    monkeypatch.setattr(P, "free_bytes", lambda p: 10 ** 13)

T0 = 1792072800.0                                                  # 14:00 UTC
M0 = 2_590_000_000_000_000                                         # monotonic ns at T0
SLUG = "btc-updown-15m-1792072800"


def env(st, feed, sess, o, dt, k="msg", pt="text", p="{}", pf=True):
    e = {"v": "raw1", "b": "b" * 64, "s": sess, "st": st, "f": feed, "e": 1, "o": o, "t": T0 + dt,
         "m": M0 + int(dt * 1e9), "k": k, "pt": pt, "n": len(p), "p": p}
    if pf:
        e["pf"] = M0 + int(dt * 1e9) - 1500
    return json.dumps(e, separators=(",", ":"), ensure_ascii=False) + "\n"


def write_chunk(root, ns, sess, stream, idx, lines, part=False):
    d = root / ns / f"session_{sess}"
    d.mkdir(parents=True, exist_ok=True)
    stem = f"{stream}_{sess}_2026101514_{idx:03d}"
    raw = "".join(lines).encode("utf-8")
    if part:
        (d / (stem + ".jsonl.part")).write_bytes(raw)
        return None
    gz = gzip.compress(raw)
    (d / (stem + ".jsonl.gz")).write_bytes(gz)
    walls = [json.loads(x).get("t", T0) for x in lines]
    m = {"gz": stem + ".jsonl.gz", "gz_bytes": len(gz), "gz_sha256": hashlib.sha256(gz).hexdigest(),
         "raw_sha256": hashlib.sha256(raw).hexdigest(), "raw_lines": len(lines), "raw_bytes": len(raw),
         "first_recv_wall": min(walls), "last_recv_wall": max(walls), "status": "complete", "stream": stream,
         "part_kept": False, "namespace": ns, "session": sess}
    (d / (stem + ".manifest.json")).write_text(json.dumps(m))
    return d / (stem + ".jsonl.gz")


def payload(i):
    return json.dumps([{"market": "0xabc", "asset_id": "111", "price": f"0.{i % 97:02d}", "size": str(i),
                        "event_type": "price_change", "seq": i, "pad": "x" * 200}], separators=(",", ":"))


def scenario(root, n=400, backup_only=(), main_sess=("M1",), weird=False):
    """main pm in one or two sessions (split in the middle), aux pmb with the same payloads, +-0.05 s later."""
    per = n // len(main_sess)
    for si, ms in enumerate(main_sess):
        lines = [env("pm", "PM:" + SLUG, ms, 1, 0.0, k="open", pt="json", p='{"epoch":1}', pf=False)]
        lines += [env("pm", "PM:" + SLUG, ms, 2 + i, i * 0.5, p=payload(i)) for i in range(si * per, (si + 1) * per)]
        write_chunk(root, "dev", ms, "pm", 1, lines)
    lines = [env("pmb", "PMB:" + SLUG, "A1", 1, 0.01, k="open", pt="json", p='{"epoch":1}', pf=False)]
    for i in range(n):
        p = payload(i) if i not in backup_only else payload(10_000 + i)
        lines.append(env("pmb", "PMB:" + SLUG, "A1", 2 + i, i * 0.5 + 0.05, p=p))
    if weird:
        lines.append('{"v":"raw1","odd": [1, 2]}\n')                # not compact JSON: kept whole
        lines.append(env("pmb", "PMB:" + SLUG, "A1", 9999, n * 0.5, p="café ✓"))
    return write_chunk(root, "second", "A1", "pmb", 1, lines)


def run(root, **kw):
    out = []
    s = P.compact(str(root), emit=out.append, **kw)
    return s, [json.loads(x) for x in out]


def ref_manifest(src_gz):
    return Path(str(src_gz).replace(".jsonl.gz", ".ref.manifest.json"))


def test_a_backup_chunk_is_compacted_and_rebuilds_byte_identically(tmp_path):
    src = scenario(tmp_path, backup_only=(5, 77), weird=True)
    s, rows = run(tmp_path)
    assert s["done"] == 1 and s["failed"] == 0 and rows[0]["result"] == "compacted"
    rm = json.loads(ref_manifest(src).read_text())
    assert rm["rebuild"]["verified"] and rm["stats"]["ref"] == 398 and rm["stats"]["literal"] == 4
    assert rm["stats"]["raw_lines"] == 1 and rm["ref"]["bytes"] < 0.5 * rm["source"]["gz_bytes"]
    assert rm["witnesses"][0]["md5"] == hashlib.md5((tmp_path / "dev/session_M1" / rm["witnesses"][0]["gz"])
                                                    .read_bytes()).hexdigest()
    assert P.verify(str(ref_manifest(src)), str(tmp_path))["ok"]
    assert src.is_file() and not list(tmp_path.rglob("*" + P.WIP))           # nothing deleted, no scratch left
    s2, rows2 = run(tmp_path)
    assert s2["done"] == 0 and rows2 == []                                   # a complete pair is not redone


def test_witnesses_from_two_main_sessions(tmp_path):
    src = scenario(tmp_path, main_sess=("M1", "M2"))
    s, rows = run(tmp_path)
    rm = json.loads(ref_manifest(src).read_text())
    assert s["done"] == 1 and {w["session"] for w in rm["witnesses"]} == {"session_M1", "session_M2"}
    assert rm["stats"]["literal"] == 1 and P.verify(str(ref_manifest(src)), str(tmp_path))["ok"]   # the open row


def test_a_witness_still_being_written_defers_the_chunk(tmp_path):
    scenario(tmp_path)
    write_chunk(tmp_path, "dev", "M1", "pm", 2, [env("pm", "PM:" + SLUG, "M1", 900, 150.0, p="{}")], part=True)
    s, rows = run(tmp_path)
    assert rows[0]["result"] == "deferred" and rows[0]["why"] == "witness_not_final" and s["done"] == 0


def test_a_changed_or_missing_witness_fails_closed(tmp_path):
    src = scenario(tmp_path)
    w = next((tmp_path / "dev/session_M1").glob("pm_*.jsonl.gz"))
    w.write_bytes(w.read_bytes()[:-3] + b"\0\0\0")
    s, rows = run(tmp_path)
    assert rows[0]["result"] == "failed" and "witness" in rows[0]["why"] and not ref_manifest(src).exists()
    w.unlink()
    s, rows = run(tmp_path)
    assert rows[0]["result"] == "failed" and src.is_file()


def test_a_source_not_matching_its_manifest_fails_closed(tmp_path):
    src = scenario(tmp_path)
    src.write_bytes(src.read_bytes() + b"\0")
    s, rows = run(tmp_path)
    assert rows[0]["result"] == "failed" and "source" in rows[0]["why"]


def test_low_disk_aborts_and_removes_only_its_scratch(tmp_path, monkeypatch):
    src = scenario(tmp_path)
    free = iter([20e9, 20e9] + [1e9] * 100)                           # admitted, then the disk fills
    monkeypatch.setattr(P, "free_bytes", lambda p: next(free))
    s, rows = run(tmp_path)
    assert rows[0]["result"] == "failed" and "reserve" in rows[0]["why"]
    assert src.is_file() and not ref_manifest(src).exists() and not list(tmp_path.rglob("*" + P.WIP))
    monkeypatch.setattr(P, "free_bytes", lambda p: 7e9)
    s, rows = run(tmp_path)
    assert s.get("skipped_run") and rows == []                       # below ADMIT_FREE_B nothing starts


def test_an_interrupted_publication_is_redone(tmp_path):
    src = scenario(tmp_path)
    run(tmp_path)
    ref_manifest(src).unlink()                                        # crash after the body, before the manifest
    (src.parent / (src.name.replace(".jsonl.gz", ".ref.gz") + P.WIP)).write_bytes(b"partial")
    s, rows = run(tmp_path)
    assert s["done"] == 1 and P.verify(str(ref_manifest(src)), str(tmp_path))["ok"]
    assert not list(tmp_path.rglob("*" + P.WIP))


def test_a_reference_outside_the_window_is_a_literal(tmp_path):
    lines = [env("pm", "PM:" + SLUG, "M1", 2, 0.0, p=payload(1))]
    write_chunk(tmp_path, "dev", "M1", "pm", 1, lines)
    src = write_chunk(tmp_path, "second", "A1", "pmb", 1,
                      [env("pmb", "PMB:" + SLUG, "A1", 2, 31.0, p=payload(1))])  # same payload, 31 s later
    s, rows = run(tmp_path)
    rm = json.loads(ref_manifest(src).read_text())
    assert rm["stats"]["ref"] == 0 and rm["stats"]["literal"] == 1 and rm["rebuild"]["verified"]


def test_the_rebuild_window_cap_fails_closed(tmp_path, monkeypatch):
    src = scenario(tmp_path)
    monkeypatch.setattr(P, "MAX_WINDOW_BYTES", 2000)
    s, rows = run(tmp_path)
    assert rows[0]["result"] == "failed" and "MAX_WINDOW_BYTES" in rows[0]["why"] and not ref_manifest(src).exists()


def test_the_manifest_is_capped_before_it_is_written(tmp_path, monkeypatch):
    src = scenario(tmp_path)
    monkeypatch.setattr(P, "MANIFEST_MAX_B", 100)
    s, rows = run(tmp_path)
    assert rows[0]["result"] == "failed" and "MANIFEST_MAX_B" in rows[0]["why"]
    assert not ref_manifest(src).exists() and not list(tmp_path.rglob("*" + P.WIP))
    assert not (src.parent / src.name.replace(".jsonl.gz", ".ref.gz")).exists()     # nothing published


def test_the_time_limit_stops_a_chunk_in_flight(tmp_path, monkeypatch):
    src = scenario(tmp_path)
    monkeypatch.setattr(P, "CHUNK_MAX_S", 0.0)
    s, rows = run(tmp_path)
    assert rows[0]["result"] == "failed" and "time limit" in rows[0]["why"] and src.is_file()
    assert not list(tmp_path.rglob("*" + P.WIP))


def test_disk_is_checked_again_after_the_rebuild(tmp_path, monkeypatch):
    src = scenario(tmp_path)
    rebuilt = []
    real = P.rebuild

    def rebuild(*a, **k):
        r = real(*a, **k)
        rebuilt.append(1)
        return r
    monkeypatch.setattr(P, "rebuild", rebuild)
    monkeypatch.setattr(P, "free_bytes", lambda p: 1e9 if rebuilt else 20e9)   # the disk fills during the rebuild
    s, rows = run(tmp_path)
    assert rebuilt and rows[0]["result"] == "failed" and "reserve (after" not in rows[0]["why"]
    assert "before publication" in rows[0]["why"] and not ref_manifest(src).exists()
    assert not (src.parent / src.name.replace(".jsonl.gz", ".ref.gz")).exists() and not list(tmp_path.rglob("*" + P.WIP))


def test_a_damaged_body_of_the_same_size_is_redone(tmp_path):
    src = scenario(tmp_path)
    run(tmp_path)
    body = src.parent / src.name.replace(".jsonl.gz", ".ref.gz")
    b = bytearray(body.read_bytes())
    b[len(b) // 2] ^= 0xFF
    body.write_bytes(bytes(b))
    s, rows = run(tmp_path)
    assert s["done"] == 1 and P.verify(str(ref_manifest(src)), str(tmp_path))["ok"]


class Events:
    def __init__(self):
        self.ev = []

    def write(self, b):
        self.ev.append("write")


def test_every_encoded_write_is_preceded_by_the_guard(tmp_path):
    src = scenario(tmp_path, n=5000)
    wit = sorted((tmp_path / "dev/session_M1").glob("pm_*.jsonl.gz"))
    out = Events()
    P.encode(src, wit, out, lambda n: None, check=lambda: out.ev.append("check"))
    writes = [i for i, e in enumerate(out.ev) if e == "write"]
    assert len(writes) >= 3
    prev = -1
    for i in writes:
        assert "check" in out.ev[prev + 1:i]                             # a guard since the previous write
        prev = i


def test_the_witness_reader_runs_the_guard(tmp_path):
    lines = [env("pm", "PM:" + SLUG, "M1", 2 + i, i * 0.001, p=payload(i)) for i in range(5000)]
    write_chunk(tmp_path, "dev", "M1", "pm", 1, lines)
    ticks = []
    list(P.witness_stream(sorted((tmp_path / "dev/session_M1").glob("pm_*.jsonl.gz")), tick=lambda: ticks.append(1)))
    assert len(ticks) == 2


def test_raw_lines_get_the_rebuild_guard_too(tmp_path):
    lines = ['{"odd": [%d]}\n' % i for i in range(4500)]                   # all kept whole (RAW)
    src = write_chunk(tmp_path, "second", "A1", "pmb", 1, lines)
    body = tmp_path / "body.gz"
    with gzip.open(body, "wb") as gz:
        enc = P.encode(src, [], gz, lambda n: None)
    assert enc["stats"]["raw_lines"] == 4500
    ticks = []
    r = P.rebuild(body, enc["dictionary"], [], tick=lambda: ticks.append(1))
    assert r["raw_lines"] == 4500 and len(ticks) == 2
    assert r["raw_sha256"] == hashlib.sha256("".join(lines).encode()).hexdigest()


def test_rebuild_hands_every_line_to_on_line_in_order(tmp_path):
    src = scenario(tmp_path, backup_only=(5,), weird=True)
    P.compact(str(tmp_path), emit=lambda x: None)
    rm = json.loads(ref_manifest(src).read_text())
    body = src.parent / rm["ref"]["name"]
    wit = [tmp_path / w["namespace"] / w["session"] / w["gz"] for w in rm["witnesses"]]
    got = []
    r = P.rebuild(body, rm["dictionary"], wit, on_line=got.append)
    assert b"".join(got) == gzip.decompress(src.read_bytes()) and len(got) == r["raw_lines"]
