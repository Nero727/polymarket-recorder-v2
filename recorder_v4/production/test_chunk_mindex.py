"""Tests for chunk_mindex.py (QMS #165r5, #166; H1 plan r5 sections 2-4 with the r2 R4 ledger).
Run: python -m pytest -q test_chunk_mindex.py"""
import gzip
import hashlib
import json
import sys
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import chunk_mindex as X  # noqa: E402

INF = float("inf")


def chunk(sd: Path, stream: str, hour: str, part: int, lines: list, *, status="complete", raw_lines=None,
          raw_sha=None, gz_bytes=None, gz_sha=None, write_gz=True) -> dict:
    sid = sd.name[len("session_"):]
    raw = b"".join(lines)
    name = f"{stream}_{sid}_{hour}_{part:03d}"
    gz = sd / f"{name}.jsonl.gz"
    data = gzip.compress(raw)
    if write_gz:
        gz.write_bytes(data)
    man = {"session": sid, "stream": stream, "hour": hour, "part": part, "status": status,
           "gz": gz.name, "gz_bytes": gz_bytes if gz_bytes is not None else len(data),
           "gz_sha256": gz_sha or hashlib.sha256(data).hexdigest(),
           "raw_sha256": raw_sha or hashlib.sha256(raw).hexdigest(),
           "raw_lines": raw_lines if raw_lines is not None else len(lines), "first_ordinal": 1, "last_ordinal": 9}
    (sd / f"{name}.manifest.json").write_text(json.dumps(man))
    return man


def env(o, m):
    return (json.dumps({"o": o, "t": 1.0, "m": m, "k": "msg", "p": "{}"}) + "\n").encode()


@pytest.fixture
def raw(tmp_path):
    for ns, sid in (("dev", "100_aa"), ("second", "200_bb")):
        (tmp_path / "raw" / ns / f"session_{sid}").mkdir(parents=True)
    return tmp_path / "raw"


@pytest.fixture
def out(tmp_path):
    return tmp_path / "mindex"


DEV = "dev/session_100_aa"


def entry(out, k):
    return json.loads((out / (k + ".json")).read_text())


def rec(out, k):
    return json.loads((out / ".ledger" / (k + ".json")).read_text())


def cycle(raw, out, aid, max_n=10, deadline=INF, rc=None, result="success"):
    """One runner pass without the shell: ledger, select, batch, settle.  Returns the batch's exit code."""
    assert X.main(["ledger", str(raw), str(out)]) == 0
    assert X.main(["select", str(out), "--id", aid, "--max", str(max_n), "--max-s", "1200"]) == 0
    if not (out / ".ledger" / "attempts" / f"{aid}.json").exists():
        return None
    b = X.cmd_batch(raw, out, aid, deadline)
    assert X.main(["settle", str(out), aid, "--exit", str(b if rc is None else rc), "--scope-result", result]) == 0
    return b


def test_min_and_max_over_all_lines_not_first_and_last(raw, out):
    chunk(raw / DEV, "pm", "2026102110", 1, [env(1, 500), env(2, 100), env(3, 900), env(4, 300)])
    assert cycle(raw, out, "a1") == 0
    e = entry(out, f"{DEV}/pm_2026102110_001")
    assert (e["status"], e["min_m"], e["max_m"], e["lines"], e["source"]) == ("ok", 100, 900, 4, "box")
    r = rec(out, f"{DEV}/pm_2026102110_001")
    assert (r["state"], r["entry_status"], r["attempts"][-1]["outcome"]) == ("written", "ok", "written")
    assert json.loads((out / ".status" / "ledger.json").read_text())["counts"] == {"written": 1}


def test_only_pm_of_dev_and_pmb_of_second(raw, out):
    chunk(raw / DEV, "spot", "2026102110", 1, [env(1, 5)])
    chunk(raw / "second" / "session_200_bb", "pmb", "2026102110", 1, [env(1, 7), env(2, 8)])
    chunk(raw / "second" / "session_200_bb", "spot", "2026102110", 1, [env(1, 5)])
    cycle(raw, out, "a1")
    files = sorted(str(p.relative_to(out)).replace("\\", "/") for p in out.glob("*/session_*/*.json"))
    assert files == ["second/session_200_bb/pmb_2026102110_001.json"]


@pytest.mark.parametrize("lines, kw, why", [
    ([env(1, 5), b"{not json\n"], {}, "not JSON"),
    ([env(1, 5), env(2, 6.5)], {}, "not an integer"),
    ([env(1, 5), env(2, True)], {}, "not an integer"),
    ([env(1, 5)], {"raw_sha": "0" * 64}, "raw_sha256"),
    ([env(1, 5)], {"raw_lines": 2}, "the manifest says 2"),
])
def test_bad_content_is_an_invalid_entry_with_its_reason(raw, out, lines, kw, why):
    chunk(raw / DEV, "pm", "2026102110", 1, lines, **kw)
    assert cycle(raw, out, "a1") == 0
    e = entry(out, f"{DEV}/pm_2026102110_001")
    assert e["status"] == "invalid" and why in e["reason"]
    assert rec(out, f"{DEV}/pm_2026102110_001")["entry_status"] == "invalid"


def test_a_gz_that_is_not_the_manifests_writes_a_failure_and_no_entry(raw, out):
    chunk(raw / DEV, "pm", "2026102110", 1, [env(1, 5)], gz_sha="f" * 64)
    cycle(raw, out, "a1")
    assert not (out / "dev").exists()
    fails = list((out / ".failures").glob("*.json"))
    assert len(fails) == 1 and json.loads(fails[0].read_text())["manifest_gz_sha256"] == "f" * 64
    assert rec(out, f"{DEV}/pm_2026102110_001")["state"] == "mismatch"


def test_an_incomplete_manifest_is_excluded_with_a_record_and_an_absent_gz_is_gone(raw, out):
    chunk(raw / DEV, "pm", "2026102110", 1, [env(1, 5)], write_gz=False)
    chunk(raw / DEV, "pm", "2026102110", 2, [env(1, 5)], status="incomplete")
    assert cycle(raw, out, "a1") is None                                  # nothing to select
    assert rec(out, f"{DEV}/pm_2026102110_001")["state"] == "gone"
    assert not (out / ".ledger" / f"{DEV}/pm_2026102110_002.json").exists()
    d = disc(out, DEV, "pm_100_aa_2026102110_002.manifest.json")
    assert (d["state"], d["reason"]) == ("excluded", "status 'incomplete'")
    s = json.loads((out / ".status" / "ledger.json").read_text())
    assert s["gone_by_session"] == {DEV: 1} and s["discovery"] == {"excluded": 1}


def test_idempotent_and_a_conflicting_entry(raw, out):
    chunk(raw / DEV, "pm", "2026102110", 1, [env(1, 5)])
    cycle(raw, out, "a1")
    p = out / f"{DEV}/pm_2026102110_001.json"
    before = p.read_bytes()
    assert cycle(raw, out, "a2") is None and p.read_bytes() == before     # written: never selected again
    doc = json.loads(before)
    doc["gz_sha256"] = "e" * 64
    p.write_text(json.dumps(doc))
    X.main(["ledger", str(raw), str(out)])
    assert rec(out, f"{DEV}/pm_2026102110_001")["state"] == "conflict"


def test_the_bound_takes_the_oldest_hours_first_and_leaves_the_rest_pending(raw, out):
    for h in ("2026102112", "2026102110", "2026102111"):
        chunk(raw / DEV, "pm", h, 1, [env(1, 5)])
    cycle(raw, out, "a1", max_n=2)
    st = {h: rec(out, f"{DEV}/pm_{h}_001")["state"] for h in ("2026102110", "2026102111", "2026102112")}
    assert st == {"2026102110": "written", "2026102111": "written", "2026102112": "pending"}
    cycle(raw, out, "a2", max_n=2)
    assert rec(out, f"{DEV}/pm_2026102112_001")["state"] == "written"


def test_a_chunk_the_batch_did_not_reach_stays_pending_without_a_failure(raw, out):
    chunk(raw / DEV, "pm", "2026102110", 1, [env(1, 5)])
    assert cycle(raw, out, "a1", deadline=0) == 3
    r = rec(out, f"{DEV}/pm_2026102110_001")
    assert (r["state"], r["failures"], r["retry_after"], r["attempts"][-1]["outcome"]) == \
        ("pending", 0, None, "not_reached")


def kill_mid_chunk(raw, out, aid, result):
    """The scope dies inside the first chunk: its begin line is written, its end line is not."""
    X.main(["ledger", str(raw), str(out)])
    X.main(["select", str(out), "--id", aid, "--max", "10", "--max-s", "1200"])
    k = json.loads((out / ".ledger" / "attempts" / f"{aid}.json").read_text())["chunks"][0]
    (out / ".ledger" / "attempts" / f"{aid}.progress").write_text(json.dumps({"begin": k}) + "\n{\"end\": \"tor")
    X.main(["settle", str(out), aid, "--exit", "137", "--scope-result", result])
    return k


def test_a_scope_killed_in_a_chunk_is_a_failure_with_backoff_then_failing(raw, out):
    chunk(raw / DEV, "pm", "2026102110", 1, [env(1, 5)])
    k = kill_mid_chunk(raw, out, "a1", "oom-kill")
    r = rec(out, k)
    assert (r["state"], r["failures"], r["attempts"][-1]["outcome"]) == ("pending", 1, "oom")
    assert r["retry_after"] > time.time() + X.BACKOFF_S - 60
    assert cycle(raw, out, "a2") is None                                  # in its backoff: not selected
    for i, res in ((2, "timeout"), (3, "exit-code")):
        p = out / ".ledger" / (k + ".json")
        d = json.loads(p.read_text())
        d["retry_after"] = 0
        p.write_text(json.dumps(d))
        kill_mid_chunk(raw, out, f"b{i}", res)
    r = rec(out, k)
    assert (r["state"], r["failures"]) == ("failing", 3)
    assert [x["outcome"] for x in r["attempts"] if "outcome" in x][-2:] == ["timeout", "failed"]
    assert json.loads((out / ".status" / "ledger.json").read_text())["needs_attention"] == \
        [{"chunk": k, "state": "failing"}]


def test_a_stale_attempt_is_settled_as_interrupted_and_the_unreached_stay_pending(raw, out):
    chunk(raw / DEV, "pm", "2026102110", 1, [env(1, 5)])
    chunk(raw / DEV, "pm", "2026102111", 1, [env(1, 6)])
    X.main(["ledger", str(raw), str(out)])
    X.main(["select", str(out), "--id", "a1", "--max", "10", "--max-s", "1200"])
    af = out / ".ledger" / "attempts" / "a1.json"
    a = json.loads(af.read_text())
    (out / ".ledger" / "attempts" / "a1.progress").write_text(json.dumps({"begin": a["chunks"][0]}) + "\n")
    a["started"] -= 1300
    af.write_text(json.dumps(a))
    X.main(["ledger", str(raw), str(out)])
    assert (out / ".ledger" / "attempts" / "a1.settled").exists()
    r0, r1 = rec(out, a["chunks"][0]), rec(out, a["chunks"][1])
    assert (r0["failures"], r0["attempts"][-1]["outcome"]) == (1, "interrupted")
    assert (r1["state"], r1["failures"], r1["attempts"][-1]["outcome"]) == ("pending", 0, "not_reached")


def test_settle_is_idempotent(raw, out):
    chunk(raw / DEV, "pm", "2026102110", 1, [env(1, 5)])
    cycle(raw, out, "a1")
    before = (out / ".ledger" / f"{DEV}/pm_2026102110_001.json").read_bytes()
    X.main(["settle", str(out), "a1", "--exit", "1", "--scope-result", "oom-kill"])
    assert (out / ".ledger" / f"{DEV}/pm_2026102110_001.json").read_bytes() == before


def test_lost_publication_returns_to_pending_and_is_indexed_again(raw, out):
    chunk(raw / DEV, "pm", "2026102110", 1, [env(1, 5)])
    cycle(raw, out, "a1")
    (out / f"{DEV}/pm_2026102110_001.json").unlink()
    X.main(["ledger", str(raw), str(out)])
    r = rec(out, f"{DEV}/pm_2026102110_001")
    assert r["state"] == "pending" and "lost publication" in r["events"][-1]["why"]
    cycle(raw, out, "a2")
    assert rec(out, f"{DEV}/pm_2026102110_001")["state"] == "written"


def test_a_chunk_that_leaves_the_box_is_gone_and_a_backfilled_entry_makes_it_written(raw, out, tmp_path):
    man = chunk(raw / DEV, "pm", "2026102110", 1, [env(1, 5), env(2, 9)])
    X.main(["ledger", str(raw), str(out)])
    keep = tmp_path / "drive"
    keep.mkdir()
    for f in (man["gz"], man["gz"].replace(".jsonl.gz", ".manifest.json")):
        (raw / DEV / f).replace(keep / f)                                 # the raw sync deleted both
    X.main(["ledger", str(raw), str(out)])
    assert rec(out, f"{DEV}/pm_2026102110_001")["state"] == "gone"
    assert X.main(["file", "dev", str(keep / man["gz"]),
                   str(keep / man["gz"].replace(".jsonl.gz", ".manifest.json")), str(out)]) == 0
    X.main(["ledger", str(raw), str(out)])
    r = rec(out, f"{DEV}/pm_2026102110_001")
    assert (r["state"], r["entry_status"]) == ("written", "ok")
    assert entry(out, f"{DEV}/pm_2026102110_001")["source"] == "drive"


def test_a_chunk_that_vanishes_during_the_batch_is_gone(raw, out):
    man = chunk(raw / DEV, "pm", "2026102110", 1, [env(1, 5)])
    X.main(["ledger", str(raw), str(out)])
    X.main(["select", str(out), "--id", "a1", "--max", "10", "--max-s", "1200"])
    (raw / DEV / man["gz"]).unlink()
    X.cmd_batch(raw, out, "a1", INF)
    X.main(["settle", str(out), "a1", "--exit", "0", "--scope-result", "success"])
    assert rec(out, f"{DEV}/pm_2026102110_001")["state"] == "gone"


def test_defer_counts_on_each_pending_record(raw, out):
    chunk(raw / DEV, "pm", "2026102110", 1, [env(1, 5)])
    X.main(["ledger", str(raw), str(out)])
    X.main(["defer", str(out), "heavy lock busy"])
    r = rec(out, f"{DEV}/pm_2026102110_001")
    assert (r["deferrals"], r["last_deferred_reason"], r["state"]) == (1, "heavy lock busy", "pending")


def test_the_backfill_file_mode_marks_drive_and_checks_the_namespace(raw, out):
    sd = raw / "second" / "session_200_bb"
    man = chunk(sd, "pmb", "2026102101", 3, [env(7, 70), env(8, 71)])
    mp = sd / "pmb_200_bb_2026102101_003.manifest.json"
    assert X.main(["file", "second", str(sd / man["gz"]), str(mp), str(out)]) == 0
    e = entry(out, "second/session_200_bb/pmb_2026102101_003")
    assert (e["source"], e["min_m"], e["max_m"]) == ("drive", 70, 71)
    assert X.main(["file", "dev", str(sd / man["gz"]), str(mp), str(out)]) == 1      # pmb is not dev's stream


def disc(out, sdir, fname):
    return json.loads((out / ".ledger" / "discovery" / (sdir + "/" + fname + ".json")).read_text())


def attention(out):
    return json.loads((out / ".status" / "ledger.json").read_text())["needs_attention"]


@pytest.mark.parametrize("field, value, why", [
    ("session", "999_zz", "its stream or session is not the file name's"),
    ("gz", "pm_100_aa_2026102110_009.jsonl.gz", "is not pm_100_aa_2026102110_001.jsonl.gz"),
    ("part", 2, "its hour or part is not the file name's"),
    ("gz_sha256", "xyz", "is not a sha256"),
])
def test_a_manifest_that_contradicts_its_name_is_an_open_discovery_record(raw, out, field, value, why):
    man = chunk(raw / DEV, "pm", "2026102110", 1, [env(1, 5)])
    mp = raw / DEV / man["gz"].replace(".jsonl.gz", ".manifest.json")
    m = json.loads(mp.read_text())
    m[field] = value
    mp.write_text(json.dumps(m))
    X.main(["ledger", str(raw), str(out)])
    assert not list((out / ".ledger").glob("*/session_*/*.json"))                # no chunk record, no entry
    d = disc(out, DEV, mp.name)
    assert d["state"] == "open" and why in d["reason"]
    assert d["name"] == {"stream": "pm", "hour": "2026102110", "part": 1}
    assert attention(out)[0]["manifest"] == f"{DEV}/{mp.name}"


def test_an_unreadable_manifest_before_the_first_pass_is_recorded_and_kept_after_it_goes(raw, out):
    mp = raw / DEV / "pm_100_aa_2026102110_001.manifest.json"
    mp.write_text('{"status": "compl')
    X.main(["ledger", str(raw), str(out)])
    d = disc(out, DEV, mp.name)
    assert (d["state"], d["reason"]) == ("open", "unreadable: JSONDecodeError")
    mp.unlink()                                                                  # the raw sync removed it
    X.main(["ledger", str(raw), str(out)])
    d = disc(out, DEV, mp.name)
    assert d["state"] == "open" and d["file_gone_utc"]
    assert attention(out)[0]["file_gone_utc"] == d["file_gone_utc"]


def test_an_open_record_resolves_when_the_manifest_validates(raw, out):
    man = chunk(raw / DEV, "pm", "2026102110", 1, [env(1, 5)])
    mp = raw / DEV / man["gz"].replace(".jsonl.gz", ".manifest.json")
    good = mp.read_text()
    mp.write_text("not json")
    X.main(["ledger", str(raw), str(out)])
    mp.write_text(good)
    cycle(raw, out, "a1")
    d = disc(out, DEV, mp.name)
    assert (d["state"], d["why_resolved"]) == ("resolved", "the manifest now validates")
    assert rec(out, f"{DEV}/pm_2026102110_001")["state"] == "written" and attention(out) == []


def test_an_entry_never_resolves_a_problem_in_a_chunk_manifest(raw, out, tmp_path):
    """QMS #166r1 R1: a backfilled entry under the name does not close the finding; it stays open, visible."""
    man = chunk(raw / DEV, "pm", "2026102110", 1, [env(1, 5)])
    mp = raw / DEV / man["gz"].replace(".jsonl.gz", ".manifest.json")
    keep = tmp_path / "drive"
    keep.mkdir()
    (keep / mp.name).write_text(mp.read_text())
    (raw / DEV / man["gz"]).replace(keep / man["gz"])
    mp.write_text("damaged")
    X.main(["ledger", str(raw), str(out)])
    mp.unlink()
    assert X.main(["file", "dev", str(keep / man["gz"]), str(keep / mp.name), str(out)]) == 0
    X.main(["ledger", str(raw), str(out)])
    d = disc(out, DEV, mp.name)
    assert d["state"] == "open" and d["file_gone_utc"] and attention(out)[0]["manifest"] == f"{DEV}/{mp.name}"


def test_an_old_entry_under_the_name_does_not_resolve_a_rejected_manifest_with_another_digest(raw, out):
    """Astra's #166r1 case: an entry for content A stays; the same-name manifest now claims content B with a
    contradictory part.  The finding stays open, keeps B's claimed digest, and stays in needs_attention."""
    chunk(raw / DEV, "pm", "2026102110", 1, [env(1, 5)])
    cycle(raw, out, "a1")
    a_sha = entry(out, f"{DEV}/pm_2026102110_001")["gz_sha256"]
    mp = raw / DEV / "pm_100_aa_2026102110_001.manifest.json"
    m = json.loads(mp.read_text())
    m.update(gz_sha256="b" * 64, part=2)
    mp.write_text(json.dumps(m))
    X.main(["ledger", str(raw), str(out)])
    X.main(["ledger", str(raw), str(out)])
    d = disc(out, DEV, mp.name)
    assert d["state"] == "open" and d["claimed"]["gz_sha256"] == "b" * 64 != a_sha
    assert [x["manifest"] for x in attention(out) if x["state"] == "discovery"] == [f"{DEV}/{mp.name}"]


def test_a_bare_json_object_under_the_name_does_not_resolve_a_problem(raw, out):
    mp = raw / DEV / "pm_100_aa_2026102110_001.manifest.json"
    mp.write_text("{")
    e = out / f"{DEV}/pm_2026102110_001.json"
    e.parent.mkdir(parents=True)
    e.write_text(json.dumps({"namespace": "dev", "session": "100_aa", "stream": "pm", "hour": "2026102110", "part": 1}))
    X.main(["ledger", str(raw), str(out)])
    X.main(["ledger", str(raw), str(out)])
    assert disc(out, DEV, mp.name)["state"] == "open" and len(attention(out)) == 1


def test_a_recovered_artefact_is_excluded_with_a_record(raw, out):
    sd = raw / "second" / "session_200_bb"
    (sd / "pmb_200_bb_2026101814_003.recovered.manifest.json").write_text(json.dumps({"status": "incomplete_tail"}))
    X.main(["ledger", str(raw), str(out)])
    d = disc(out, "second/session_200_bb", "pmb_200_bb_2026101814_003.recovered.manifest.json")
    assert (d["state"], d["reason"]) == ("excluded", "a recovered artefact, not a chunk")
    assert attention(out) == []


def test_a_missing_namespace_directory_is_an_error_not_an_empty_inventory(raw, out):
    (raw / "second" / "session_200_bb").rmdir()
    (raw / "second").rmdir()
    with pytest.raises(RuntimeError, match="is not a directory"):
        X.cmd_ledger(raw, out)


# ------------------------------------------------------------------ compacted pmb chunks: the verified rebuild
import pmb_ref as P  # noqa: E402  (the repo's decoder, which chunk_mindex loads here as well)

T0, M0, SLUG = 1792072800.0, 2_590_000_000_000_000, "btc-updown-15m-1792072800"


def penv(st, feed, sess, o, dt, p):
    e = {"v": "raw1", "b": "b" * 64, "s": sess, "st": st, "f": feed, "e": 1, "o": o, "t": T0 + dt,
         "m": M0 + int(dt * 1e9), "k": "msg", "pt": "text", "n": len(p), "p": p, "pf": M0 + int(dt * 1e9) - 1500}
    return json.dumps(e, separators=(",", ":"), ensure_ascii=False) + "\n"


def pchunk(raw, ns, sid, stream, lines):
    d = raw / ns / f"session_{sid}"
    stem = f"{stream}_{sid}_2026101514_001"
    data = "".join(lines).encode()
    gz = gzip.compress(data)
    (d / (stem + ".jsonl.gz")).write_bytes(gz)
    walls = [json.loads(x)["t"] for x in lines]
    (d / (stem + ".manifest.json")).write_text(json.dumps({
        "gz": stem + ".jsonl.gz", "gz_bytes": len(gz), "gz_sha256": hashlib.sha256(gz).hexdigest(),
        "raw_sha256": hashlib.sha256(data).hexdigest(), "raw_lines": len(lines), "first_recv_wall": min(walls),
        "last_recv_wall": max(walls), "status": "complete", "stream": stream, "part_kept": False, "namespace": ns,
        "session": sid, "hour": "2026101514", "part": 1, "first_ordinal": 1, "last_ordinal": len(lines)}))
    return d / (stem + ".jsonl.gz")


@pytest.fixture
def compacted(raw, monkeypatch):
    """A main pm chunk and a backup pmb chunk with the same payloads, compacted by pmb_ref itself; then the full
    backup chunk (gz and manifest) removed as stage 3 does.  Returns (the backup's lines, its gz path)."""
    pay = [json.dumps([{"market": "0xabc", "price": f"0.{i % 97:02d}", "seq": i, "pad": "x" * 200}]) for i in range(60)]
    pchunk(raw, "dev", "100_aa", "pm", [penv("pm", "PM:" + SLUG, "100_aa", 1 + i, i * 0.5, p) for i, p in enumerate(pay)])
    lines = [penv("pmb", "PMB:" + SLUG, "200_bb", 1 + i, i * 0.5 + 0.05, p) for i, p in enumerate(pay)]
    gz = pchunk(raw, "second", "200_bb", "pmb", lines)
    monkeypatch.setattr(P, "free_bytes", lambda p: 10 ** 13)
    assert P.compact(str(raw), emit=lambda x: None)["done"] == 1
    gz.unlink()
    Path(str(gz).replace(".jsonl.gz", ".manifest.json")).unlink()
    return lines, gz


PMB = "second/session_200_bb/pmb_2026101514_001"


def test_a_compacted_chunk_is_indexed_through_the_verified_rebuild(raw, out, compacted):
    lines, _ = compacted
    assert cycle(raw, out, "a1") == 0
    e = entry(out, PMB)
    ms = [json.loads(x)["m"] for x in lines]
    assert (e["status"], e["read"], e["lines"], e["min_m"], e["max_m"]) == ("ok", "rebuild", 60, min(ms), max(ms))
    assert e["witnesses"][0]["gz"] == "pm_100_aa_2026101514_001.jsonl.gz" and len(e["decoder_sha256"]) == 64
    assert entry(out, f"{DEV}/pm_2026101514_001")["read"] == "gz"
    assert rec(out, PMB)["state"] == "written"


def test_a_compacted_chunk_without_its_witness_is_gone_and_stays_gone(raw, out, compacted):
    (raw / DEV / "pm_100_aa_2026101514_001.jsonl.gz").unlink()
    (raw / DEV / "pm_100_aa_2026101514_001.manifest.json").unlink()
    cycle(raw, out, "a1")
    r = rec(out, PMB)
    assert r["state"] == "gone" and "witness" in r["events"][-1]["why"]
    assert not (out / (PMB + ".json")).exists()
    assert cycle(raw, out, "a2") is None and rec(out, PMB)["state"] == "gone"     # not selected again


def test_a_damaged_reference_body_is_a_mismatch_with_a_failure_record(raw, out, compacted):
    body = raw / "second/session_200_bb/pmb_200_bb_2026101514_001.ref.gz"
    b = bytearray(body.read_bytes())
    b[-12] ^= 0xFF
    body.write_bytes(bytes(b))
    cycle(raw, out, "a1")
    assert rec(out, PMB)["state"] == "mismatch" and not (out / (PMB + ".json")).exists()
    f = json.loads(next((out / ".failures").glob("second_*.json")).read_text())
    assert f["read"] == "rebuild" and "body" in f["detail"]


def test_a_witness_that_differs_is_a_mismatch(raw, out, compacted):
    w = raw / DEV / "pm_100_aa_2026101514_001.jsonl.gz"
    w.write_bytes(w.read_bytes() + b"\0")
    cycle(raw, out, "a1")
    assert rec(out, PMB)["state"] == "mismatch"


def test_the_ref_backfill_marks_drive(raw, out, compacted):
    rm = raw / "second/session_200_bb/pmb_200_bb_2026101514_001.ref.manifest.json"
    assert X.main(["ref", str(rm), str(raw), str(out)]) == 0
    e = entry(out, PMB)
    assert (e["source"], e["read"], e["status"]) == ("drive", "rebuild", "ok")
    X.main(["ledger", str(raw), str(out)])
    assert rec(out, PMB)["state"] == "written"


def test_a_reference_manifest_naming_another_chunk_is_a_discovery_problem(raw, out, monkeypatch):
    pay = [json.dumps([{"seq": i, "pad": "x" * 50}]) for i in range(20)]
    pchunk(raw, "dev", "100_aa", "pm", [penv("pm", "PM:" + SLUG, "100_aa", 1 + i, i * 0.5, p) for i, p in enumerate(pay)])
    pchunk(raw, "second", "200_bb", "pmb", [penv("pmb", "PMB:" + SLUG, "200_bb", 1 + i, i * 0.5 + 0.05, p)
                                            for i, p in enumerate(pay)])
    monkeypatch.setattr(P, "free_bytes", lambda p: 10 ** 13)
    assert P.compact(str(raw), emit=lambda x: None)["done"] == 1
    rm = raw / "second/session_200_bb/pmb_200_bb_2026101514_001.ref.manifest.json"
    d = json.loads(rm.read_text())
    d["source"]["gz_sha256"] = "a" * 64
    rm.write_text(json.dumps(d))
    X.main(["ledger", str(raw), str(out)])
    f = disc(out, "second/session_200_bb", rm.name)
    assert (f["state"], f["reason"]) == ("open", "it names another chunk than the chunk manifest")
    assert rec(out, PMB)["chunk"]["manifest"] == "pmb_200_bb_2026101514_001.manifest.json"   # listed from it
    cycle(raw, out, "a1")
    assert entry(out, PMB)["read"] == "gz"
    X.main(["ledger", str(raw), str(out)])                                # the next pass sees the entry
    d = disc(out, "second/session_200_bb", rm.name)
    assert (d["state"], d["reason"]) == ("resolved", "it names another chunk than the chunk manifest")


def test_a_malformed_reference_manifest_of_a_compacted_chunk_is_open_and_lists_nothing(raw, out, compacted):
    rm = raw / "second/session_200_bb/pmb_200_bb_2026101514_001.ref.manifest.json"
    rm.write_text("{")
    X.main(["ledger", str(raw), str(out)])
    assert disc(out, "second/session_200_bb", rm.name)["state"] == "open"
    assert not (out / ".ledger" / (PMB + ".json")).exists()


def test_run_selects_then_reads_and_a_replayed_settle_counts_once(raw, out):
    chunk(raw / DEV, "pm", "2026102110", 1, [env(1, 5)])
    X.main(["ledger", str(raw), str(out)])
    assert X.main(["run", str(raw), str(out), "a1", "--max", "5", "--max-s", "1200", "--deadline", "9e12"]) == 0
    assert entry(out, f"{DEV}/pm_2026102110_001")["status"] == "ok"
    p = out / ".ledger" / f"{DEV}/pm_2026102110_001.json"
    d = json.loads(p.read_text())                     # a crash after this record was settled as a failure,
    d["state"], d["failures"] = "pending", 1          # before the .settled marker was written
    d["attempts"][-1]["outcome"] = "oom"
    p.write_text(json.dumps(d))
    X.main(["settle", str(out), "a1", "--exit", "137", "--scope-result", "oom-kill"])
    assert json.loads(p.read_text())["failures"] == 1                     # the replay does not count it twice
