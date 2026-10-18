"""Offline tests for health_upload.py (QMS #151, #151r1): a fake rclone over a local directory standing for the Drive
folder (copyto honours --ignore-existing; a hook can change the folder after a listing, as another writer would).
Run from recorder_v4/production:  python -m pytest -q test_health_upload.py"""
import hashlib
import json
import shutil
from pathlib import Path

import health_upload as HU


class FakeDrive:
    def __init__(self, root: Path):
        self.root, self.calls, self.fail_copy, self.no_md5 = root, [], False, set()
        self.after_list = []                                       # callables run once, after the next listing
        root.mkdir()

    def __call__(self, args):
        self.calls.append(args)
        if args[0] == "lsjson":
            out = json.dumps([{"Name": p.name, "Size": p.stat().st_size,
                               "Hashes": {} if p.name in self.no_md5 else
                               {"md5": hashlib.md5(p.read_bytes()).hexdigest()}}
                              for p in sorted(self.root.iterdir())])
            while self.after_list:
                self.after_list.pop(0)()
            return out
        if args[0] == "copyto":
            if self.fail_copy:
                raise RuntimeError("rclone: quota")
            src, dst = args[-2], self.root / args[-1].rsplit("/", 1)[1]
            if "--ignore-existing" in args and dst.exists():
                return ""
            shutil.copyfile(src, dst)
            return ""
        raise AssertionError(args)


def setup(tmp_path):
    loc = tmp_path / "health"
    loc.mkdir()
    return loc, FakeDrive(tmp_path / "drive")


def copies(d):
    return [a for a in d.calls if a[0] == "copyto"]


def test_new_grown_and_unchanged(tmp_path):
    loc, d = setup(tmp_path)
    (loc / "chrony_20261017.jsonl").write_text("c\n")
    (loc / "aux_interruptions.jsonl").write_text("a\n")
    (loc / ".x.tmp").write_text("skip")
    assert HU.sync(loc, "drive:h", d, lambda s: None) == 0
    assert sorted(p.name for p in d.root.iterdir()) == ["aux_interruptions.jsonl", "chrony_20261017.jsonl"]
    assert all("--ignore-existing" in a for a in copies(d))        # new files: no-clobber
    with open(loc / "aux_interruptions.jsonl", "a") as fh:
        fh.write("b\n")                                            # append-only growth
    n = len(copies(d))
    log = []
    assert HU.sync(loc, "drive:h", d, log.append) == 0
    assert (d.root / "aux_interruptions.jsonl").read_text() == "a\nb\n" and len(copies(d)) == n + 1
    assert "prefix" in log[0] and "--ignore-existing" not in copies(d)[-1]
    assert HU.sync(loc, "drive:h", d, lambda s: None) == 0 and len(copies(d)) == n + 1   # all current: no upload


def test_rewritten_file_is_never_overwritten(tmp_path):
    loc, d = setup(tmp_path)
    (d.root / "service_check.jsonl").write_text("old line\n")
    (loc / "service_check.jsonl").write_text("new content, longer\n")      # not an extension of the Drive copy
    log = []
    assert HU.sync(loc, "drive:h", d, log.append) == 1
    assert (d.root / "service_check.jsonl").read_text() == "old line\n"
    c = [p.name for p in d.root.iterdir() if ".conflict_" in p.name]
    assert len(c) == 1 and (d.root / c[0]).read_text() == "new content, longer\n" and "CONFLICT" in log[0]
    n = len(copies(d))
    assert HU.sync(loc, "drive:h", d, lambda s: None) == 1 and len(copies(d)) == n   # the conflict copy only once


def test_a_taken_conflict_name_is_never_overwritten(tmp_path):     # #151 R3
    loc, d = setup(tmp_path)
    (d.root / "s.jsonl").write_bytes(b"old line\n")
    (loc / "s.jsonl").write_bytes(b"new content, longer\n")          # bytes: the conflict name is the md5's
    cname = "s.jsonl.conflict_" + hashlib.md5(b"new content, longer\n").hexdigest()[:12]
    (d.root / cname).write_bytes(b"someone else's bytes\n")        # the computed name holds other content
    log = []
    assert HU.sync(loc, "drive:h", d, log.append) == 1
    assert (d.root / cname).read_bytes() == b"someone else's bytes\n" and copies(d) == []
    assert "NOT on Drive" in log[0]


def test_a_destination_appearing_after_the_listing_is_kept(tmp_path):   # #151 R3
    loc, d = setup(tmp_path)
    (loc / "a.jsonl").write_text("mine\n")
    d.after_list.append(lambda: (d.root / "a.jsonl").write_text("theirs\n"))
    log = []
    assert HU.sync(loc, "drive:h", d, log.append) == 1
    assert (d.root / "a.jsonl").read_text() == "theirs\n" and "was kept" in log[0]


def test_a_prefix_copy_changed_after_the_listing_is_not_replaced(tmp_path):
    loc, d = setup(tmp_path)
    (d.root / "a.jsonl").write_text("a\n")
    (loc / "a.jsonl").write_text("a\nb\n")
    d.after_list.append(lambda: (d.root / "a.jsonl").write_text("a\nX\n"))   # another writer, after the first listing
    log = []
    assert HU.sync(loc, "drive:h", d, log.append) == 1
    assert (d.root / "a.jsonl").read_text() == "a\nX\n" and "changed since the listing" in log[0]


def test_shorter_or_unhashed_drive_copy_is_kept(tmp_path):
    loc, d = setup(tmp_path)
    (d.root / "a.jsonl").write_text("a\nb\n")
    (loc / "a.jsonl").write_text("a\n")                             # local shorter than Drive
    (d.root / "b.jsonl").write_text("x\n")
    (loc / "b.jsonl").write_text("x\ny\n")
    d.no_md5.add("b.jsonl")                                        # no md5 on Drive: no prefix proof
    assert HU.sync(loc, "drive:h", d, lambda s: None) == 1
    assert (d.root / "a.jsonl").read_text() == "a\nb\n" and (d.root / "b.jsonl").read_text() == "x\n"


def test_failed_upload_is_reported_and_others_go_on(tmp_path):
    loc, d = setup(tmp_path)
    (loc / "a.jsonl").write_text("a\n")
    d.fail_copy = True
    log = []
    assert HU.sync(loc, "drive:h", d, log.append) == 1 and "upload failed" in log[0]
    d.fail_copy = False
    assert HU.sync(loc, "drive:h", d, lambda s: None) == 0 and (d.root / "a.jsonl").read_text() == "a\n"


def test_upload_is_verified(tmp_path):
    loc, d = setup(tmp_path)
    (loc / "a.jsonl").write_text("a\n")
    real = d.__call__

    def corrupt(args):
        out = real(args)
        if args[0] == "copyto":
            (d.root / "a.jsonl").write_text("z\n")                  # Drive ends up with other bytes
        return out
    log = []
    assert HU.sync(loc, "drive:h", corrupt, log.append) == 1 and "after the upload" in log[0]
