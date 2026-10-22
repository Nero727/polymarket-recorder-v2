"""Tests for the m-index backfill from Drive (QMS #169 r1: seal inventory, Drive reads, positive absence, bounded
scratch).  Run: python -m pytest -q test_chunk_mindex_backfill.py"""
import json
import os
import shutil
import sys
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import chunk_mindex as X  # noqa: E402
from test_chunk_mindex import DEV, INF, SLUG, P, chunk, disc, entry, env, out, pchunk, penv, raw  # noqa: E402,F401

BT = 1792540800                                   # 2026-10-21 00:00 UTC: the test boot
DS, SS = "1792550000_aa", "1792550001_bb"         # this boot's dev and second sessions
TODAY = "20261022"
DK = f"dev/session_{DS}/pm_2026102110_001"


class LocalDrive:
    """The transport's interface over a local directory, with injected failures."""

    def __init__(self, root, fail=()):
        self.root, self.fail, self.calls = root, set(fail), []

    def ls(self, rel, dirs=False):
        """As rclone: a directory that does not exist is an error (exit 3), never an empty result."""
        self.calls.append(("ls", rel))
        if rel in self.fail:
            raise X.TransportError("injected")
        d = self.root / rel
        if not d.is_dir():
            raise X.TransportError("exit 3: directory not found")
        return {n for n in os.listdir(d) if (d / n).is_dir() == dirs}

    def fetch(self, rel, dest, max_b):
        self.calls.append(("fetch", rel))
        if rel in self.fail:
            raise X.TransportError("injected")
        src = self.root / rel
        if not src.is_file() or src.stat().st_size > max_b:
            raise X.TransportError("absent or too big")
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(src, dest)


@pytest.fixture
def bf(tmp_path):
    """raw (this boot's sessions, empty), drive (the same layout) and seals roots."""
    r = {k: tmp_path / k for k in ("raw", "drive", "seals", "mindex")}
    for root in (r["raw"], r["drive"]):
        (root / "dev" / f"session_{DS}").mkdir(parents=True)
        (root / "second" / f"session_{SS}").mkdir(parents=True)
    for ns in ("dev", "second"):
        (r["seals"] / ns).mkdir(parents=True)
    r["bt"] = BT
    return r


def seal(bf, ns, day, sid, mans, status="complete"):
    chunks = [{k: m[k] for k in ("stream", "hour", "part", "gz", "gz_bytes", "gz_sha256", "raw_sha256", "raw_lines",
                                 "first_ordinal", "last_ordinal")} for m in mans]
    doc = {"day": day, "namespace": ns, "status": status,
           "sessions": [{"session": sid, "status": status, "chunks": chunks}]}
    (bf["seals"] / ns / f"{day}.json").write_text(json.dumps(doc))


def empty_seals(bf, day="20261021"):
    for ns, sid in (("dev", DS), ("second", SS)):
        if not (bf["seals"] / ns / f"{day}.json").exists():
            seal(bf, ns, day, sid, [])


def ledger(bf):
    assert X.cmd_ledger(bf["raw"], bf["mindex"], bf["seals"], bf["bt"], TODAY) == 0


def drun(bf, aid, drive, max_n=20):
    ledger(bf)
    X.cmd_run(bf["raw"], bf["mindex"], aid, max_n, 1200, INF, transport=drive)
    if (bf["mindex"] / ".ledger" / "attempts" / f"{aid}.json").exists():
        X.settle(bf["mindex"], aid, 0, "success")


def drec(bf, k):
    return json.loads((bf["mindex"] / ".ledger" / (k + ".json")).read_text())


def dstatus(bf):
    return json.loads((bf["mindex"] / ".status" / "ledger.json").read_text())


def test_a_sealed_chunk_that_left_the_box_is_gone_then_read_from_drive(bf):
    man = chunk(bf["drive"] / "dev" / f"session_{DS}", "pm", "2026102110", 1, [env(1, 50), env(2, 20), env(3, 90)])
    seal(bf, "dev", "20261021", DS, [man])
    empty_seals(bf)
    ledger(bf)
    r = drec(bf, DK)
    assert r["state"] == "gone" and r["seal"]["day"] == "20261021" and r["seal"]["status"] == "complete"
    drun(bf, "a1", LocalDrive(bf["drive"]))
    e = entry(bf["mindex"], DK)
    assert (e["source"], e["read"], e["min_m"], e["max_m"]) == ("drive", "gz", 20, 90)
    assert drec(bf, DK)["state"] == "written"
    assert not (bf["mindex"] / ".scratch" / "a1").exists()


def test_a_listing_without_the_object_is_missing_with_its_remote_path(bf):
    man = chunk(bf["drive"] / "dev" / f"session_{DS}", "pm", "2026102110", 1, [env(1, 5)])
    (bf["drive"] / "dev" / f"session_{DS}" / man["gz"]).unlink()
    seal(bf, "dev", "20261021", DS, [man])
    empty_seals(bf)
    drun(bf, "a1", LocalDrive(bf["drive"]))
    r = drec(bf, DK)
    assert r["state"] == "missing" and f"dev/session_{DS}/{man['gz']}" in r["events"][-1]["why"]
    assert {"chunk": DK, "state": "missing"} in dstatus(bf)["needs_attention"]


def test_a_transport_failure_is_an_attempt_failure_never_missing(bf):
    man = chunk(bf["drive"] / "dev" / f"session_{DS}", "pm", "2026102110", 1, [env(1, 5)])
    seal(bf, "dev", "20261021", DS, [man])
    empty_seals(bf)
    drun(bf, "a1", LocalDrive(bf["drive"], fail={f"dev/session_{DS}"}))
    r = drec(bf, DK)
    assert (r["state"], r["failures"]) == ("gone", 1) and r["retry_after"] > time.time()
    assert "transport" in r["attempts"][-1]["detail"]


def test_a_drive_manifest_that_is_not_the_records_chunk_is_a_mismatch(bf):
    sd = bf["drive"] / "dev" / f"session_{DS}"
    man = chunk(sd, "pm", "2026102110", 1, [env(1, 5)])
    seal(bf, "dev", "20261021", DS, [man])
    empty_seals(bf)
    mp = sd / man["gz"].replace(".jsonl.gz", ".manifest.json")
    m = json.loads(mp.read_text())
    m["raw_lines"] = 7
    mp.write_text(json.dumps(m))
    drun(bf, "a1", LocalDrive(bf["drive"]))
    assert drec(bf, DK)["state"] == "mismatch" and not (bf["mindex"] / (DK + ".json")).exists()


@pytest.mark.parametrize("knob, value", [("RESERVE_B", 10 ** 18), ("SCRATCH_MAX_B", 10)])
def test_the_disk_reserve_and_the_scratch_bound_defer_without_failure(bf, monkeypatch, knob, value):
    man = chunk(bf["drive"] / "dev" / f"session_{DS}", "pm", "2026102110", 1, [env(1, 5)])
    seal(bf, "dev", "20261021", DS, [man])
    empty_seals(bf)
    monkeypatch.setattr(X, knob, value)
    drun(bf, "a1", LocalDrive(bf["drive"]))
    r = drec(bf, DK)
    assert (r["state"], r["failures"], r["attempts"][-1]["outcome"]) == ("gone", 0, "deferred")
    assert not (bf["mindex"] / ".scratch" / "a1").exists()


def test_leftover_scratch_is_removed_when_a_run_starts(bf):
    left = bf["mindex"] / ".scratch" / "old" / "work" / "x.gz"
    left.parent.mkdir(parents=True)
    left.write_bytes(b"x" * 100)
    empty_seals(bf)
    ledger(bf)
    X.cmd_run(bf["raw"], bf["mindex"], "a1", 5, 1200, INF, transport=LocalDrive(bf["drive"]))
    assert not (bf["mindex"] / ".scratch" / "old").exists()


def test_seal_problems_are_open_discovery_records(bf):
    man = chunk(bf["drive"] / "dev" / f"session_{DS}", "pm", "2026102110", 1, [env(1, 5)])
    seal(bf, "dev", "20261021", DS, [dict(man, hour="2026102010")])     # not an hour of the seal's day
    (bf["seals"] / "second" / "20261021.json").write_text("{")          # does not parse
    ledger(bf)
    att = {a["manifest"]: a["reason"] for a in dstatus(bf)["needs_attention"] if a["state"] == "discovery"}
    assert att[f"dev/seals/20261021.json~{DS}~0"] == "its hour is not an hour of the seal's day"
    assert att["second/seals/20261021.json"].startswith("unreadable")
    assert not (bf["mindex"] / ".ledger" / (DK + ".json")).exists()


def test_an_expected_seal_that_is_absent_is_open_until_it_appears(bf):
    seal(bf, "dev", "20261021", DS, [])
    ledger(bf)
    assert [a["manifest"] for a in dstatus(bf)["needs_attention"]] == ["second/seals/20261021.json"]
    seal(bf, "second", "20261021", SS, [])
    ledger(bf)
    assert dstatus(bf)["needs_attention"] == []
    d = json.loads((bf["mindex"] / ".ledger" / "discovery" / "second" / "seals" / "20261021.json.json").read_text())
    assert (d["state"], d["why_resolved"]) == ("resolved", "the seal now validates")


def test_a_seal_that_disagrees_with_the_box_manifest_is_a_conflict(bf):
    man = chunk(bf["raw"] / "dev" / f"session_{DS}", "pm", "2026102110", 1, [env(1, 5)])
    seal(bf, "dev", "20261021", DS, [dict(man, raw_lines=99)])
    empty_seals(bf)
    ledger(bf)
    assert drec(bf, DK)["state"] == "conflict"
    att = [a for a in dstatus(bf)["needs_attention"] if a["state"] == "discovery"]
    assert len(att) == 2 and all("raw_lines" in a["reason"] for a in att)            # the seal's and the box's
    assert {a["manifest"].split("/")[1] for a in att} == {"seals", f"session_{DS}"}


def test_an_incomplete_seal_lists_its_valid_entries_with_the_status_and_older_sessions_are_skipped(bf):
    man = chunk(bf["drive"] / "dev" / f"session_{DS}", "pm", "2026102110", 1, [env(1, 5)])
    seal(bf, "dev", "20261021", DS, [man], status="incomplete")
    empty_seals(bf)
    d = json.loads((bf["seals"] / "dev" / "20261021.json").read_text())
    old = dict(man, gz=man["gz"].replace(DS, "1792000000_zz"))
    d["sessions"].append({"session": "1792000000_zz", "status": "complete", "chunks": [old]})
    (bf["seals"] / "dev" / "20261021.json").write_text(json.dumps(d))
    ledger(bf)
    assert drec(bf, DK)["seal"]["status"] == "incomplete"
    assert not (bf["mindex"] / ".ledger" / "dev" / "session_1792000000_zz").exists()


def test_a_changed_claimed_digest_with_the_same_reason_is_refreshed(raw, out):
    """#166r2 non-blocking note: claimed fields are refreshed even when the state and the reason stay."""
    man = chunk(raw / DEV, "pm", "2026102110", 1, [env(1, 5)])
    mp = raw / DEV / man["gz"].replace(".jsonl.gz", ".manifest.json")
    m = json.loads(mp.read_text())
    m.update(part=2, gz_sha256="b" * 64)
    mp.write_text(json.dumps(m))
    X.main(["ledger", str(raw), str(out)])
    m["gz_sha256"] = "c" * 64
    mp.write_text(json.dumps(m))
    X.main(["ledger", str(raw), str(out)])
    assert disc(out, DEV, mp.name)["claimed"]["gz_sha256"] == "c" * 64


@pytest.fixture
def compacted_on_drive(bf, monkeypatch):
    """A main pm chunk and a compacted backup pmb chunk of this boot (day 10-15), made by pmb_ref, then moved to
    Drive the way the sync and stage 3 leave them: the dev gz and manifest, the pmb manifest and reference pair (the
    full backup chunk is never uploaded); nothing on the box; both sealed."""
    pay = [json.dumps([{"market": "0xabc", "price": f"0.{i % 97:02d}", "seq": i, "pad": "x" * 200}]) for i in range(40)]
    rd, rs = bf["raw"] / "dev" / f"session_{DS}", bf["raw"] / "second" / f"session_{SS}"
    pchunk(bf["raw"], "dev", DS, "pm", [penv("pm", "PM:" + SLUG, DS, 1 + i, i * 0.5, p) for i, p in enumerate(pay)])
    lines_b = [penv("pmb", "PMB:" + SLUG, SS, 1 + i, i * 0.5 + 0.05, p) for i, p in enumerate(pay)]
    pchunk(bf["raw"], "second", SS, "pmb", lines_b)
    monkeypatch.setattr(P, "free_bytes", lambda p: 10 ** 13)
    assert P.compact(str(bf["raw"]), emit=lambda x: None)["done"] == 1
    mans = {}
    for ns, src in (("dev", rd), ("second", rs)):
        dst = bf["drive"] / ns / src.name
        for f in list(src.iterdir()):
            if f.name.endswith(".manifest.json") and ".ref." not in f.name:
                mans[ns] = json.loads(f.read_text())
            if f.name.startswith("pmb_") and f.name.endswith(".jsonl.gz"):
                f.unlink()
                continue
            f.replace(dst / f.name)
    bf["bt"] = 1792000000
    for ns, sid in (("dev", DS), ("second", SS)):
        seal(bf, ns, "20261015", sid, [mans[ns]])
    for d in ("20261016", "20261017", "20261018", "20261019", "20261020", "20261021"):
        empty_seals(bf, d)
    for d in ("20261014",):
        empty_seals(bf, d)
    return lines_b


def test_a_compacted_chunk_is_rebuilt_from_drive_with_its_witness_from_the_cache(bf, compacted_on_drive):
    lines = compacted_on_drive
    drive = LocalDrive(bf["drive"])
    drun(bf, "a1", drive)
    pk = f"second/session_{SS}/pmb_2026101514_001"
    e = entry(bf["mindex"], pk)
    ms = [json.loads(x)["m"] for x in lines]
    assert (e["source"], e["read"], e["status"], e["min_m"], e["max_m"]) == ("drive", "rebuild", "ok", min(ms), max(ms))
    assert e["first_ordinal"] is not None                       # from the seal
    assert drec(bf, pk)["state"] == "written" and drec(bf, f"dev/session_{DS}/pm_2026101514_001")["state"] == "written"
    fetched = [r for c, r in drive.calls if c == "fetch"]
    assert fetched.count(f"dev/session_{DS}/pm_{DS}_2026101514_001.jsonl.gz") == 1   # the witness came from the cache


class Done:
    def __init__(self, rc, out=b"", err=b""):
        self.returncode, self.stdout, self.stderr = rc, out, err


def test_rclone_passes_the_lock_descriptor_and_maps_its_exit_codes(monkeypatch, tmp_path):
    seen = []

    def run(cmd, **kw):
        seen.append((cmd, kw))
        return outcomes.pop(0)
    monkeypatch.setattr(X.subprocess, "run", run)
    r = X.Rclone("drive:Recorder v4 raw/", 7)
    outcomes = [Done(0, b'[{"Name": "a.gz"}]'), Done(3, err=b"error in ListJSON: directory not found"),
                Done(3, err=b"permission denied"), Done(1)]
    assert r.ls("dev/s") == {"a.gz"}
    assert seen[0][0][-1] == "drive:Recorder v4 raw/dev/s" and seen[0][1]["pass_fds"] == (7,) and seen[0][1]["timeout"]
    for _ in range(3):                                             # #170 R3: every non-zero exit, exit 3 included,
        with pytest.raises(X.TransportError):                      # is a failure, never absence
            r.ls("dev/y")
    outcomes = [Done(8)]                                           # --max-transfer reached
    with pytest.raises(X.TransportError):
        r.fetch("dev/s/a.gz", tmp_path / "a.gz", 10)
    assert "--max-transfer" in seen[-1][0] and seen[-1][0][seen[-1][0].index("--max-transfer") + 1] == "10"


def test_a_witness_absent_everywhere_makes_the_pmb_chunk_missing_with_the_witness_path(bf, compacted_on_drive):
    w = bf["drive"] / "dev" / f"session_{DS}" / f"pm_{DS}_2026101514_001.jsonl.gz"
    w.unlink()
    drun(bf, "a1", LocalDrive(bf["drive"]))
    r = drec(bf, f"second/session_{SS}/pmb_2026101514_001")
    assert r["state"] == "missing" and w.name in r["events"][-1]["why"]


# ------------------------------------------------------------------ #170 R1: the reference manifest and the scratch
PK = f"second/session_{SS}/pmb_2026101514_001"


def edit_ref(bf, fn):
    rm = bf["drive"] / "second" / f"session_{SS}" / f"pmb_{SS}_2026101514_001.ref.manifest.json"
    d = json.loads(rm.read_text())
    fn(d)
    rm.write_text(json.dumps(d))


@pytest.mark.parametrize("name, fn", [
    ("negative witness size", lambda d: d["witnesses"][0].update(gz_bytes=-5)),
    ("boolean witness size", lambda d: d["witnesses"][0].update(gz_bytes=True)),
    ("fractional body size", lambda d: d["ref"].update(bytes=12.5)),
    ("negative body size", lambda d: d["ref"].update(bytes=-1)),
    ("traversal session", lambda d: d["witnesses"][0].update(session="../../etc")),
    ("absolute witness name", lambda d: d["witnesses"][0].update(gz="/tmp/x.jsonl.gz")),
    ("witness of another stream", lambda d: d["witnesses"][0].update(gz=d["witnesses"][0]["gz"].replace("pm_", "spot_"))),
    ("source of another chunk", lambda d: d["source"].update(raw_lines=1)),
])
def test_a_malformed_reference_manifest_fails_durably_before_any_witness_transfer(bf, compacted_on_drive, name, fn):
    edit_ref(bf, fn)
    (bf["drive"] / "dev" / f"session_{DS}" / f"pm_{DS}_2026101514_001.jsonl.gz").rename(bf["raw"] / "w.gz")
    drive = LocalDrive(bf["drive"])
    drun(bf, "a1", drive)
    r = drec(bf, PK)
    assert r["state"] == "mismatch", name                            # a durable failure record, never missing
    assert "reference manifest" in json.loads(next((bf["mindex"] / ".failures").glob("second_*.json")).read_text())["detail"]
    fetched = [x for c, x in drive.calls if c == "fetch"]
    assert fetched == [f"second/session_{SS}/pmb_{SS}_2026101514_001.ref.manifest.json"]   # nothing after it


@pytest.mark.parametrize("rel, size", [("../x", 10), ("/abs/x", 10), ("a/./b", 10), ("a//b", 10), ("a\\b", 10),
                                       ("a/b", -1), ("a/b", True), ("a/b", 1.5)])
def test_the_scratch_refuses_unsafe_paths_and_sizes_before_transferring(bf, rel, size):
    sc = X.Scratch(bf["mindex"], "t")
    drive = LocalDrive(bf["drive"])
    with pytest.raises(ValueError):
        sc.get(drive, rel, size)
    assert drive.calls == []


# ------------------------------------------------------------------ #170 R2: contradictory claims
@pytest.mark.parametrize("order", ["good first", "bad first"])
def test_contradictory_duplicate_seal_entries_are_a_conflict_with_evidence_and_no_publication(bf, order):
    man = chunk(bf["drive"] / "dev" / f"session_{DS}", "pm", "2026102110", 1, [env(1, 5)])
    bad = dict(man, raw_sha256="d" * 64)
    seal(bf, "dev", "20261021", DS, [man, bad] if order == "good first" else [bad, man])
    empty_seals(bf)
    drun(bf, "a1", LocalDrive(bf["drive"]))
    r = drec(bf, DK)
    assert r["state"] == "conflict" and len(r["conflicting_claims"]) == 2
    assert {c["claimed"]["raw_sha256"] for c in r["conflicting_claims"]} == {man["raw_sha256"], "d" * 64}
    assert all(c["source"] == "seal" and c["seal"]["day"] == "20261021" for c in r["conflicting_claims"])
    assert not (bf["mindex"] / (DK + ".json")).exists()             # nothing published
    att = [a for a in dstatus(bf)["needs_attention"] if a["state"] == "discovery"]
    assert len(att) == 2 and all("raw_sha256" in a["reason"] for a in att)


def test_a_seal_that_differs_from_an_existing_record_makes_a_conflict_and_a_discovery_record(bf):
    man = chunk(bf["drive"] / "dev" / f"session_{DS}", "pm", "2026102110", 1, [env(1, 5)])
    seal(bf, "dev", "20261021", DS, [man])
    empty_seals(bf)
    ledger(bf)
    assert drec(bf, DK)["state"] == "gone"
    seal(bf, "dev", "20261021", DS, [dict(man, gz_bytes=man["gz_bytes"] + 1)])
    ledger(bf)
    r = drec(bf, DK)
    assert r["state"] == "conflict" and {c["source"] for c in r["conflicting_claims"]} == {"record", "seal"}
    att = [a for a in dstatus(bf)["needs_attention"] if a["state"] == "discovery"]
    assert len(att) == 1 and "ledger record" in att[0]["reason"] and "gz_bytes" in att[0]["reason"]


def test_a_box_seal_conflict_keeps_the_seals_provenance_on_the_record(bf):
    man = chunk(bf["raw"] / "dev" / f"session_{DS}", "pm", "2026102110", 1, [env(1, 5)])
    seal(bf, "dev", "20261021", DS, [dict(man, raw_lines=99)])
    empty_seals(bf)
    ledger(bf)
    r = drec(bf, DK)
    src = {c["source"]: c for c in r["conflicting_claims"]}
    assert r["state"] == "conflict" and src["box"]["manifest"].endswith(".manifest.json")
    assert src["seal"]["seal"]["path"].endswith("20261021.json") and src["seal"]["claimed"]["raw_lines"] == 99


# ------------------------------------------------------------------ #170 R3: absence and its evidence
def test_an_absent_session_directory_is_missing_only_through_its_parents_listing(bf):
    man = chunk(bf["drive"] / "dev" / f"session_{DS}", "pm", "2026102110", 1, [env(1, 5)])
    seal(bf, "dev", "20261021", DS, [man])
    empty_seals(bf)
    shutil.rmtree(bf["drive"] / "dev" / f"session_{DS}")
    drun(bf, "a1", LocalDrive(bf["drive"]))
    r = drec(bf, DK)
    assert r["state"] == "missing"
    ev = r["attempts"][-1]["detail"]["absent"][0]
    assert (ev["listed"], ev["directory_absent"]) == ("dev", f"session_{DS}") and ev["observed_utc"]


def test_a_failing_parent_listing_is_an_attempt_failure(bf):
    man = chunk(bf["drive"] / "dev" / f"session_{DS}", "pm", "2026102110", 1, [env(1, 5)])
    seal(bf, "dev", "20261021", DS, [man])
    empty_seals(bf)
    shutil.rmtree(bf["drive"] / "dev" / f"session_{DS}")
    drun(bf, "a1", LocalDrive(bf["drive"], fail={"dev"}))
    r = drec(bf, DK)
    assert (r["state"], r["failures"]) == ("gone", 1)


def test_cached_listings_keep_their_own_observation_time(bf, monkeypatch):
    sd = bf["drive"] / "dev" / f"session_{DS}"
    m1 = chunk(sd, "pm", "2026102110", 1, [env(1, 5)])
    m2 = chunk(sd, "pm", "2026102110", 2, [env(1, 6)])
    (sd / m1["gz"]).unlink()
    (sd / m2["gz"]).unlink()
    seal(bf, "dev", "20261021", DS, [m1, m2])
    empty_seals(bf)
    ledger(bf)
    ticks = iter(f"2026-10-22T10:00:{s:02d}Z" for s in range(60))
    monkeypatch.setattr(X, "utc", lambda t=None: next(ticks))
    X.cmd_run(bf["raw"], bf["mindex"], "a1", 5, 1200, INF, transport=LocalDrive(bf["drive"]))
    monkeypatch.undo()
    X.settle(bf["mindex"], "a1", 0, "success")
    t = [drec(bf, f"dev/session_{DS}/pm_2026102110_00{p}")["attempts"][-1]["detail"]["absent"][0]["observed_utc"]
         for p in (1, 2)]
    assert t[0] == t[1]                                            # one listing, observed once, not restamped


# ------------------------------------------------------------------ #170r1 R2: an unknown ordinal never masks two known
@pytest.fixture
def ref_on_box(bf, monkeypatch):
    """A compacted pmb chunk of this boot (day 10-15) whose full manifest stage 3 has removed: the box lists it from its
    reference manifest only, with no ordinals.  Returns its source manifest (for seal claims)."""
    pay = [json.dumps([{"seq": i, "pad": "y" * 80}]) for i in range(30)]
    pchunk(bf["raw"], "dev", DS, "pm", [penv("pm", "PM:" + SLUG, DS, 1 + i, i * 0.5, p) for i, p in enumerate(pay)])
    gb = pchunk(bf["raw"], "second", SS, "pmb", [penv("pmb", "PMB:" + SLUG, SS, 1 + i, i * 0.5 + 0.05, p)
                                                 for i, p in enumerate(pay)])
    monkeypatch.setattr(P, "free_bytes", lambda p: 10 ** 13)
    assert P.compact(str(bf["raw"]), emit=lambda x: None)["done"] == 1
    mp = Path(str(gb).replace(".jsonl.gz", ".manifest.json"))
    man = json.loads(mp.read_text())
    gb.unlink()
    mp.unlink()
    bf["bt"] = 1792000000                                          # 2026-10-14: seals from then to yesterday
    for d in ("20261014", "20261016", "20261017", "20261018", "20261019", "20261020", "20261021"):
        empty_seals(bf, d)
    return dict(man, stream="pmb")


def two_ordinal_claims(bf, man, order):
    a, b = dict(man, first_ordinal=1, last_ordinal=30), dict(man, first_ordinal=101, last_ordinal=130)
    d = {"day": "20261015", "namespace": "second", "status": "complete",
         "sessions": [{"session": SS, "status": "complete", "chunks": [a, b] if order == 0 else [b, a]}]}
    (bf["seals"] / "second" / "20261015.json").write_text(json.dumps(d))
    seal(bf, "dev", "20261015", DS, [])


@pytest.mark.parametrize("order", [0, 1])
def test_contradictory_seal_ordinals_behind_an_ordinal_less_box_listing_are_a_conflict(bf, ref_on_box, order):
    two_ordinal_claims(bf, ref_on_box, order)
    drun(bf, "a1", LocalDrive(bf["drive"]))
    r = drec(bf, PK)
    assert r["state"] == "conflict" and set(r["events"][-1]["why"].split(" on ")[1].split(", ")) == \
        {"first_ordinal", "last_ordinal"}
    src = sorted(c["source"] for c in r["conflicting_claims"])
    assert src == ["box", "seal", "seal"]
    assert {c["claimed"]["first_ordinal"] for c in r["conflicting_claims"] if c["source"] == "seal"} == {1, 101}
    assert not (bf["mindex"] / (PK + ".json")).exists()             # nothing published
    att = [a for a in dstatus(bf)["needs_attention"] if a["state"] == "discovery"]
    assert len(att) == 3                                            # two seal claims and the box's reference manifest


def test_an_existing_record_without_ordinals_does_not_mask_contradictory_seal_ordinals(bf, ref_on_box):
    assert X.cmd_ledger(bf["raw"], bf["mindex"]) == 0               # no seals yet: listed from the reference only
    r = drec(bf, PK)
    assert r["chunk"]["first_ordinal"] is None and r["state"] == "pending"
    two_ordinal_claims(bf, ref_on_box, 0)
    ledger(bf)
    r = drec(bf, PK)
    assert r["state"] == "conflict"
    assert sorted(c["source"] for c in r["conflicting_claims"]) == ["box", "record", "seal", "seal"]
    assert not (bf["mindex"] / (PK + ".json")).exists()


def test_agreeing_seal_ordinals_fill_an_ordinal_less_box_listing(bf, ref_on_box):
    seal(bf, "second", "20261015", SS, [dict(ref_on_box, first_ordinal=1, last_ordinal=30)])
    seal(bf, "dev", "20261015", DS, [])
    ledger(bf)
    r = drec(bf, PK)
    assert (r["state"], r["chunk"]["first_ordinal"], r["chunk"]["last_ordinal"]) == ("pending", 1, 30)
