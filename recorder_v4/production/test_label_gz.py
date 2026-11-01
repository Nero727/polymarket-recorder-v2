"""Tests of the gzip label storage and its conversion (QMS #178 D1, R1, R2): eligibility.py / rv4_research.py `Label`,
write_label, and convert_labels.py.  The fixture world of test_eligibility_research.py builds real labels.
Run: python -m pytest -q test_label_gz.py
"""
import gzip
import hashlib
import inspect
import json
import os
import pathlib
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import convert_labels as C  # noqa: E402
import eligibility as E  # noqa: E402
import rv4_research as R  # noqa: E402
import pytest  # noqa: E402
from test_eligibility_research import H, SID, W, get, items, produce, since, world  # noqa: E402,F401

KEYS = ("window_ts", "hour", "session", "leg", "state", "label_file", "label_sha256", "label_version", "mode")


def sha(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()


def old_world(tmp):
    """Two versions of H stored as plain .json, as every label was before #178 (v2 names v1 by file sha256)."""
    roots, drive = world(tmp)
    produce(tmp, roots, drive)
    (roots["cov"] / f"coverage_dev_{H}.json").write_text(json.dumps({"sessions": {f"session_{SID}": {
        "status": "unknown", "problems": ["x"]}}}))
    assert produce(tmp, roots, drive) == [(H, "v2")]
    lab = tmp / "labels"
    for g in lab.glob("eligibility_*.json.gz"):
        g.with_suffix("").write_bytes(gzip.decompress(g.read_bytes()))
        g.unlink()
    return roots, drive, lab


def names(lab):
    return sorted(p.name for p in lab.glob("eligibility_*"))


def slim(its):
    return [{k: x.get(k) for k in KEYS} for x in its]


class FakeRemote:
    target = "fake:labels"

    def __init__(self, files=None):
        self.files, self.fail = dict(files or {}), set()

    def upload(self, d):
        if "upload" in self.fail:
            self.fail.discard("upload")
            raise RuntimeError("upload interrupted")
        for p in d.glob("eligibility_*.json.gz"):
            b = p.read_bytes()
            if p.name in self.files and self.files[p.name] != b:
                raise C.Stop("immutable: differs")
            self.files[p.name] = b

    def listing(self):
        return {n: hashlib.md5(b).hexdigest() for n, b in self.files.items()}

    def delete(self, name):
        if "delete" in self.fail:
            raise C.Stop("delete failed")
        del self.files[name]


def remote_as_uploaded(lab):
    return FakeRemote({p.name: p.read_bytes() for p in lab.glob("eligibility_*.json")})


def conv(lab, ledger, remote, **kw):
    return C.Converter(lab, C.Ledger(ledger), remote, reserve_b=0, say=lambda *_: None, **kw)


# ---------------------------------------------------------------- R1: one logical version, content identity
def test_mixed_forms_are_one_logical_version_and_the_chain_holds(tmp_path):
    roots, drive, lab = old_world(tmp_path)
    v1, v2 = (lab / f"eligibility_{H}_v{k}.json" for k in (1, 2))
    g2 = Path(f"{v2}.gz")
    g2.write_bytes(gzip.compress(v2.read_bytes(), mtime=0))
    content2 = v2.read_bytes()
    v2.unlink()                                                     # v1 plain, v2 gzip
    st, doc, lb, h = R.label_for(lab, H)
    assert st == "ok" and lb.name == v2.name and h == hashlib.sha256(content2).hexdigest()
    assert doc["supersedes"] == {"file": v1.name, "sha256": sha(v1)}
    v2.write_bytes(content2)                                        # both forms, equal: collapsed
    assert [k for k, _ in R.versions(lab, H)] == [1, 2] == [k for k, _ in E.versions(lab, H)]
    assert R.label_for(lab, H)[0] == "ok"
    it = get(items(tmp_path, roots), W, "UP")
    assert it["label_file"] == v2.name and it["label_sha256"] == hashlib.sha256(content2).hexdigest()


def test_conflicting_or_unreadable_forms_fail_closed(tmp_path):
    roots, drive, lab = old_world(tmp_path)
    v1, v2 = (lab / f"eligibility_{H}_v{k}.json" for k in (1, 2))
    pin1, pin2, content2 = sha(v1), sha(v2), v2.read_bytes()
    g2 = Path(f"{v2}.gz")
    g2.write_bytes(gzip.compress(content2.replace(b'"version": 2', b'"version":  2'), mtime=0))   # differs
    assert R.label_for(lab, H)[0] == "invalid"                      # the newest: never v1 instead
    assert R.label_for(lab, H, as_of=pin2)[0] == "invalid"          # its pin cannot be confirmed
    assert R.label_for(lab, H, as_of=pin1)[0] == "ok"               # v1 itself is intact and pinned
    assert {x["state"] for x in items(tmp_path, roots)} == {"invalid"}
    out = produce(tmp_path, roots, drive)
    assert out and out[0][0] == H and out[0][1].startswith("refused") and len(R.versions(lab, H)) == 2
    v2.unlink()
    g2.write_bytes(gzip.compress(content2, mtime=0)[:-20])         # truncated: the only form of v2
    assert R.label_for(lab, H)[0] == "invalid" and R.label_for(lab, H, as_of=pin2)[0] == "invalid"
    assert produce(tmp_path, roots, drive)[0][1].startswith("refused")


def test_a_broken_predecessor_form_invalidates_the_chain(tmp_path):
    roots, drive, lab = old_world(tmp_path)
    v1 = lab / f"eligibility_{H}_v1.json"
    Path(f"{v1}.gz").write_bytes(b"\x1f\x8b not gzip")
    assert R.label_for(lab, H)[0] == "invalid"


def test_publication_is_write_once_across_both_names(tmp_path):
    lab = tmp_path / "labels"
    lab.mkdir()
    (lab / f"eligibility_{H}_v3.json").write_text("{}")
    with pytest.raises(FileExistsError):
        E.write_label(lab, H, 3, {"x": 1})
    E.write_label(lab, H, 4, {"x": 1})
    with pytest.raises(FileExistsError):
        E.write_label(lab, H, 4, {"x": 2})
    assert not (lab / f"eligibility_{H}_v4.json").exists()


def test_write_label_stores_the_bytes_write_once_wrote(tmp_path):
    doc = {"a": [1, 2], "text": "é–", "p": tmp_path / "x", "big": 2 ** 70}
    E.write_once(tmp_path / "a.json", doc)
    g = E.write_label(tmp_path / "l", H, 1, doc)
    assert gzip.decompress(g.read_bytes()) == (tmp_path / "a.json").read_bytes().replace(os.linesep.encode(), b"\n")
    hdr = g.read_bytes()[:10]
    assert hdr[4:8] == b"\0\0\0\0" and not hdr[3] & 0x08                # mtime 0, no file name in the header


def test_the_two_modules_carry_the_same_label_code():
    for name in ("LabelError", "Label", "label_versions"):
        assert inspect.getsource(getattr(E, name)) == inspect.getsource(getattr(R, name))
    assert E.LABEL_RE.pattern == R.LABEL_RE.pattern


def test_after_conversion_the_next_version_names_the_logical_predecessor(tmp_path):
    roots, drive, lab = old_world(tmp_path)
    pin2 = sha(lab / f"eligibility_{H}_v2.json")
    assert conv(lab, tmp_path / "ledger.jsonl", remote_as_uploaded(lab)).run() == 0
    (roots["cov"] / f"coverage_dev_{H}.json").write_text(json.dumps({"sessions": {f"session_{SID}": {
        "status": "ok", "problems": []}}}))
    assert produce(tmp_path, roots, drive) == [(H, "v3")]
    doc = json.loads(dict(R.versions(lab, H))[3].read()[0])
    assert doc["supersedes"] == {"file": f"eligibility_{H}_v2.json", "sha256": pin2}
    assert R.label_for(lab, H)[0] == "ok"


# ---------------------------------------------------------------- R2: the conversion
def test_conversion_keeps_identity_pins_versions_and_the_stats_cache(tmp_path):
    roots, drive, lab = old_world(tmp_path)
    cur, pins = slim(items(tmp_path, roots)), {H: sha(lab / f"eligibility_{H}_v2.json")}
    hist = slim(items(tmp_path, roots, as_of=pins))
    old_pin = {H: sha(lab / f"eligibility_{H}_v1.json")}
    hist1 = slim(items(tmp_path, roots, as_of=old_pin))
    stats = (lab / ".stats" / f"{H}.json").read_bytes()
    remote = remote_as_uploaded(lab)
    led = tmp_path / "ledger.jsonl"
    assert conv(lab, led, remote).run() == 0
    assert names(lab) == [f"eligibility_{H}_v1.json.gz", f"eligibility_{H}_v2.json.gz"]
    assert sorted(remote.files) == names(lab)                       # the remote .json are gone, the .gz are there
    assert slim(items(tmp_path, roots)) == cur
    assert slim(items(tmp_path, roots, as_of=pins)) == hist and slim(items(tmp_path, roots, as_of=old_pin)) == hist1
    assert (lab / ".stats" / f"{H}.json").read_bytes() == stats
    n = len(C.Ledger(led).lines())
    assert conv(lab, led, remote).run() == 0 and len(C.Ledger(led).lines()) == n      # idempotent
    steps = {(r["phase"], r["step"]) for r in C.Ledger(led).lines()}
    assert {("gz", "done"), ("local", "intent"), ("local", "done"), ("remote", "intent"), ("remote", "done")} <= steps


def test_a_failed_remote_check_deletes_nothing(tmp_path):
    roots, drive, lab = old_world(tmp_path)

    class Bad(FakeRemote):
        def listing(self):
            return {n: "0" * 32 for n in self.files}

    with pytest.raises(C.Stop, match="not md5-equal"):
        conv(lab, tmp_path / "l.jsonl", Bad(remote_as_uploaded(lab).files)).run()
    assert all((lab / f"eligibility_{H}_v{k}.json").exists() for k in (1, 2))


def test_a_failed_ledger_write_prevents_the_deletion(tmp_path, monkeypatch):
    roots, drive, lab = old_world(tmp_path)
    real = C.Ledger.add

    def add(self, rec):
        if rec.get("step") == "intent":
            raise OSError("ledger unwritable")
        return real(self, rec)

    monkeypatch.setattr(C.Ledger, "add", add)
    remote = remote_as_uploaded(lab)
    with pytest.raises(OSError):
        conv(lab, tmp_path / "l.jsonl", remote).run()
    assert all((lab / f"eligibility_{H}_v{k}.json").exists() for k in (1, 2))
    assert all(n.endswith(".gz") or n in remote.files for n in names(lab))


@pytest.mark.parametrize("where", ["upload", "before_unlink", "after_unlink", "remote_delete", "stale_tmp"])
def test_an_interruption_at_any_step_resumes_to_the_same_end(tmp_path, monkeypatch, where):
    roots, drive, lab = old_world(tmp_path)
    cur = slim(items(tmp_path, roots))
    remote, led = remote_as_uploaded(lab), tmp_path / "l.jsonl"
    if where == "upload":
        remote.fail.add("upload")
        with pytest.raises(RuntimeError):
            conv(lab, led, remote).run()
    elif where == "before_unlink":
        real = pathlib.Path.unlink

        def unlink(self, *a, **k):
            if self.name.endswith("_v2.json"):
                monkeypatch.setattr(pathlib.Path, "unlink", real)
                raise KeyboardInterrupt
            return real(self, *a, **k)

        monkeypatch.setattr(pathlib.Path, "unlink", unlink)
        with pytest.raises(KeyboardInterrupt):
            conv(lab, led, remote).run()
        monkeypatch.setattr(pathlib.Path, "unlink", real)
    elif where == "after_unlink":
        real = C.Ledger.add
        hit = []

        def add(self, rec):
            if rec.get("phase") == "local" and rec.get("step") == "done" and not hit:
                hit.append(1)
                raise KeyboardInterrupt
            return real(self, rec)

        monkeypatch.setattr(C.Ledger, "add", add)
        with pytest.raises(KeyboardInterrupt):
            conv(lab, led, remote).run()
        monkeypatch.setattr(C.Ledger, "add", real)
    elif where == "remote_delete":
        remote.fail.add("delete")
        with pytest.raises(C.Stop):
            conv(lab, led, remote).run()
        remote.fail.discard("delete")
    else:
        (lab / f".eligibility_{H}_v1.json.gz.tmp99999").write_bytes(b"partial")
    assert conv(lab, led, remote).run() == 0
    assert names(lab) == [f"eligibility_{H}_v1.json.gz", f"eligibility_{H}_v2.json.gz"]
    assert sorted(remote.files) == names(lab) and not list(lab.glob(".eligibility_*"))
    assert slim(items(tmp_path, roots)) == cur and C.Ledger(led).open_intents() == []


def test_an_existing_different_gz_is_a_conflict(tmp_path):
    roots, drive, lab = old_world(tmp_path)
    Path(f"{lab / f'eligibility_{H}_v1.json'}.gz").write_bytes(gzip.compress(b"{}", mtime=0))
    with pytest.raises(C.Stop, match="conflict"):
        conv(lab, tmp_path / "l.jsonl", remote_as_uploaded(lab)).run()
    assert (lab / f"eligibility_{H}_v1.json").exists() and (lab / f"eligibility_{H}_v2.json").exists()


def test_rollback_after_a_partial_deletion_restores_what_old_code_reads(tmp_path):
    roots, drive, lab = old_world(tmp_path)
    old_sha = {k: sha(lab / f"eligibility_{H}_v{k}.json") for k in (1, 2)}
    remote = remote_as_uploaded(lab)

    class Half(FakeRemote):                                         # only v1's .gz is seen on the remote
        def listing(self):
            return {n: m for n, m in super().listing().items() if "_v2" not in n}

    half = Half(remote.files)
    with pytest.raises(C.Stop):
        conv(lab, tmp_path / "l.jsonl", half).run()
    assert not (lab / f"eligibility_{H}_v1.json").exists() and (lab / f"eligibility_{H}_v2.json").exists()
    assert conv(lab, tmp_path / "l.jsonl", half).rollback() == 0
    plain = sorted(lab.glob(f"eligibility_{H}_v*.json"))           # what the old code globs and hashes
    assert [p.name for p in plain] == [f"eligibility_{H}_v{k}.json" for k in (1, 2)]
    assert {k: sha(lab / f"eligibility_{H}_v{k}.json") for k in (1, 2)} == old_sha
    v2 = json.loads((lab / f"eligibility_{H}_v2.json").read_text())
    assert v2["supersedes"] == {"file": f"eligibility_{H}_v1.json", "sha256": old_sha[1]}    # the old chain rule
    assert R.label_for(lab, H)[0] == "ok" and R.label_for(lab, H, as_of=old_sha[1])[0] == "ok"


def test_the_reserve_and_the_dry_run_write_nothing(tmp_path):
    roots, drive, lab = old_world(tmp_path)
    before = names(lab)
    with pytest.raises(C.Stop, match="reserve"):
        C.Converter(lab, C.Ledger(tmp_path / "l.jsonl"), remote_as_uploaded(lab), reserve_b=10 ** 18,
                    say=lambda *_: None).run()
    assert conv(lab, tmp_path / "l.jsonl", remote_as_uploaded(lab), dry=True).run() == 0
    assert names(lab) == before and not (tmp_path / "l.jsonl").exists()


def test_a_busy_lock_does_nothing(tmp_path):
    roots, drive, lab = old_world(tmp_path)
    lk = tmp_path / ".eligibility.lock"
    held = C.lock(lk)
    try:
        assert C.main([str(lab), str(tmp_path / "l.jsonl"), str(lk)], remote=remote_as_uploaded(lab)) == 3
    finally:
        held.close()
    assert C.main([str(lab), str(tmp_path / "l.jsonl"), str(lk)], remote=remote_as_uploaded(lab)) == 0


# ---------------------------------------------------------------- #178r1
@pytest.mark.parametrize("bad", ["corrupt", "conflicting"])
@pytest.mark.parametrize("sup_sha", ["missing", "null"])
def test_an_unreadable_predecessor_never_validates_whatever_the_successor_says(tmp_path, bad, sup_sha):   # r1-1
    roots, drive, lab = old_world(tmp_path)
    v1, v2 = (lab / f"eligibility_{H}_v{k}.json" for k in (1, 2))
    doc = json.loads(v2.read_text())
    if sup_sha == "missing":
        doc["supersedes"].pop("sha256")
    else:
        doc["supersedes"]["sha256"] = None
    v2.write_text(json.dumps(doc))
    if bad == "corrupt":
        Path(f"{v1}.gz").write_bytes(b"\x1f\x8b broken")
    else:
        Path(f"{v1}.gz").write_bytes(gzip.compress(v1.read_bytes() + b" ", mtime=0))
    assert R.label_for(lab, H)[0] == "invalid"
    assert {x["state"] for x in items(tmp_path, roots)} == {"invalid"}


def test_a_successor_naming_a_good_predecessor_without_a_valid_sha_is_invalid(tmp_path):
    roots, drive, lab = old_world(tmp_path)
    v2 = lab / f"eligibility_{H}_v2.json"
    doc = json.loads(v2.read_text())
    doc["supersedes"]["sha256"] = "XYZ"
    v2.write_text(json.dumps(doc))
    assert R.label_for(lab, H)[0] == "invalid"


def test_rollback_preflights_the_whole_expansion_and_then_verifies(tmp_path):              # r1-4
    roots, drive, lab = old_world(tmp_path)
    pins = {k: sha(lab / f"eligibility_{H}_v{k}.json") for k in (1, 2)}
    assert conv(lab, tmp_path / "l.jsonl", remote_as_uploaded(lab)).run() == 0
    assert names(lab) == [f"eligibility_{H}_v1.json.gz", f"eligibility_{H}_v2.json.gz"]
    with pytest.raises(C.Stop, match="rollback needs"):
        C.Converter(lab, C.Ledger(tmp_path / "l.jsonl"), None, reserve_b=10 ** 18, say=lambda *_: None).rollback()
    assert names(lab) == [f"eligibility_{H}_v1.json.gz", f"eligibility_{H}_v2.json.gz"]   # nothing written
    assert conv(lab, tmp_path / "l.jsonl", None).rollback() == 0
    assert {k: sha(lab / f"eligibility_{H}_v{k}.json") for k in (1, 2)} == pins
    assert R.label_for(lab, H, as_of=pins[1])[0] == "ok" and R.label_for(lab, H)[0] == "ok"


def test_a_failed_directory_sync_prevents_every_deletion(tmp_path, monkeypatch):            # r1-5
    roots, drive, lab = old_world(tmp_path)

    def broken(d):
        raise OSError("fsync of the directory failed")

    monkeypatch.setattr(C, "fsync_dir", broken)
    with pytest.raises(OSError):
        conv(lab, tmp_path / "new" / "l.jsonl", remote_as_uploaded(lab)).run()
    assert all((lab / f"eligibility_{H}_v{k}.json").exists() for k in (1, 2))


def test_the_dry_run_creates_no_ledger(tmp_path):
    roots, drive, lab = old_world(tmp_path)
    assert conv(lab, tmp_path / "d" / "l.jsonl", remote_as_uploaded(lab), dry=True).run() == 0
    assert not (tmp_path / "d").exists()


@pytest.mark.skipif(os.name == "nt", reason="an inherited flock descriptor: Linux")
def test_an_inherited_lock_is_accepted_only_when_it_is_the_lock_and_ours(tmp_path):     # r1-3
    import fcntl
    roots, drive, lab = old_world(tmp_path)
    lk, other = tmp_path / ".eligibility.lock", tmp_path / "other"
    other.write_text("")
    with open(lk, "a+") as mine:
        fcntl.flock(mine, fcntl.LOCK_EX)
        args = [str(lab), str(tmp_path / "l.jsonl"), str(lk), "--rollback"]
        assert C.main(args + ["--lock-fd", str(mine.fileno())], remote=None) == 0      # the held lock itself
        with open(other) as o:
            assert C.main(args + ["--lock-fd", str(o.fileno())], remote=None) == 3     # another file
        with open(lk, "a+") as second:                                                  # the file, not our lock
            assert C.main(args + ["--lock-fd", str(second.fileno())], remote=None) == 3


# ---------------------------------------------------------------- #178r2-1: retries never take existence for durability
def test_a_retry_after_a_failed_sync_syncs_again_before_any_deletion(tmp_path, monkeypatch):
    roots, drive, lab = old_world(tmp_path)
    calls, state = [], {"fail": True}

    def fs(d):
        calls.append(("fsync", str(d)))
        if state["fail"]:
            raise OSError("dir fsync")

    monkeypatch.setattr(C, "fsync_dir", fs)
    remote, led = remote_as_uploaded(lab), tmp_path / "led" / "l.jsonl"
    for _ in range(2):                                              # the first attempt, then a retry on that state
        with pytest.raises(OSError):
            conv(lab, led, remote).run()
        assert all((lab / f"eligibility_{H}_v{k}.json").exists() for k in (1, 2))
        assert all(f"eligibility_{H}_v{k}.json" in remote.files for k in (1, 2))
    state["fail"] = False
    real = pathlib.Path.unlink

    def ul(self, *a, **k):
        calls.append(("unlink", self.name))
        return real(self, *a, **k)

    monkeypatch.setattr(pathlib.Path, "unlink", ul)
    calls.clear()
    assert conv(lab, led, remote).run() == 0
    first = calls.index(("unlink", f"eligibility_{H}_v1.json"))
    synced = {d for k, d in calls[:first] if k == "fsync"}
    assert {str(lab), str(led.parent), str(led.parent.parent)} <= synced


def test_a_ledger_whose_directory_sync_failed_is_synced_again_by_the_next_process(tmp_path, monkeypatch):
    roots, drive, lab = old_world(tmp_path)
    led = tmp_path / "led" / "l.jsonl"

    def fs(d):
        if Path(d) == led.parent:
            raise OSError("ledger dir fsync")

    monkeypatch.setattr(C, "fsync_dir", fs)
    remote = remote_as_uploaded(lab)
    for _ in range(2):
        with pytest.raises(OSError):
            conv(lab, led, remote).run()
        assert all((lab / f"eligibility_{H}_v{k}.json").exists() for k in (1, 2))


def test_a_rollback_retry_syncs_before_it_declares_success(tmp_path, monkeypatch):
    roots, drive, lab = old_world(tmp_path)
    assert conv(lab, tmp_path / "l.jsonl", remote_as_uploaded(lab)).run() == 0
    calls, state = [], {"fail": True}

    def fs(d):
        calls.append(str(d))
        if state["fail"]:
            raise OSError("dir fsync")

    monkeypatch.setattr(C, "fsync_dir", fs)
    for _ in range(2):                                              # the plain names exist after the first attempt
        with pytest.raises(OSError):
            conv(lab, tmp_path / "l.jsonl", None).rollback()
    state["fail"] = False
    calls.clear()
    assert conv(lab, tmp_path / "l.jsonl", None).rollback() == 0 and str(lab) in calls
