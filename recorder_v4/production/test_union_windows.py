"""Tests for union_windows.py (H1 r0-r5, #171, #172).  The fixture writes a box tree (session manifests, chunks, day
seals, coverage files, session_boot records, a segments result), indexes it with the real m-index, then runs the
producer.  Run: python -m pytest -q test_union_windows.py"""
import gzip
import hashlib
import json
import sys
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import chunk_mindex as X  # noqa: E402
import pmb_ref as P  # noqa: E402
import union_windows as U  # noqa: E402
from test_chunk_mindex_backfill import LocalDrive  # noqa: E402

INF = float("inf")
T0, M0 = 1792072800, 2_590_000_000_000_000        # 2026-10-15 14:00 UTC and its monotonic reading
H = "2026101514"
W = T0 + 900                                      # the window 14:15-14:30 (dt 900..1800)
SLUG = f"btc-updown-15m-{W}"
UP, DN = "111", "222"
BOOT, OTHER = "d2137d07-1323-485e-946a-e008e7f6927a", "0aaaaaaa-1323-485e-946a-e008e7f6927a"
BT, TODAY = T0 - 100000, "20261016"


def sha(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def mono(dt: float) -> int:
    return M0 + int(round(dt * 1e9))


def trade(tx, asset=UP, price="0.5"):
    return json.dumps({"market": "0xm", "asset_id": asset, "price": price, "size": "1", "fee_rate_bps": "0",
                       "side": "BUY", "timestamp": "1", "event_type": "last_trade_price", "transaction_hash": tx})


def envl(stream, feed, sid, o, dt, p, k="msg"):
    e = {"v": "raw1", "b": "b" * 64, "s": sid, "st": stream, "f": feed, "e": 1, "o": o, "t": T0 + dt, "m": mono(dt),
         "k": k, "pt": "text", "n": len(p), "p": p, "pf": 0}
    return json.dumps(e, separators=(",", ":")) + "\n"


def write_chunk(d, ns, stream, sid, hour, part, lines):
    stem = f"{stream}_{sid}_{hour}_{part:03d}"
    data = "".join(lines).encode()
    gz = gzip.compress(data, mtime=0)
    (d / (stem + ".jsonl.gz")).write_bytes(gz)
    walls = [json.loads(x)["t"] for x in lines]
    man = {"gz": stem + ".jsonl.gz", "gz_bytes": len(gz), "gz_sha256": sha(gz), "raw_sha256": sha(data),
           "raw_lines": len(lines), "first_recv_wall": min(walls), "last_recv_wall": max(walls), "status": "complete",
           "stream": stream, "part_kept": False, "namespace": ns, "session": sid, "hour": hour, "part": part,
           "first_ordinal": 1, "last_ordinal": len(lines)}
    (d / (stem + ".manifest.json")).write_text(json.dumps(man))
    return man


SEAL_KEYS = ("stream", "hour", "part", "gz", "gz_bytes", "gz_sha256", "raw_sha256", "raw_lines", "first_ordinal",
             "last_ordinal")


class World:
    def __init__(self, tmp: Path):
        for k in ("raw", "mindex", "cov", "boot", "seals", "seg", "out", "drive"):
            setattr(self, k, tmp / k)
        self.ss: dict = {}
        self.loss: list = []
        self.cov_status: dict = {}

    def add(self, ns, start, stop=None, tag=None, boot=BOOT, attributed=True, final=None, mono_shift=0):
        sid = f"{T0 + start}_{tag or ('aa' if ns == 'dev' else 'bb')}"
        self.ss[(ns, sid)] = {"start": start, "stop": stop, "boot": boot, "attributed": attributed,
                              "final": final or {}, "msgs": [], "epochs": None, "mono_shift": mono_shift}
        return ns, sid

    def msg(self, key, dt, p):
        self.ss[key]["msgs"].append((dt, p))

    def both(self, dt, tx, asset=UP, lag=0.2):
        self.msg(self.S, dt, trade(tx, asset))
        self.msg(self.B, dt + lag, trade(tx, asset))

    # ------------------------------------------------------------------ writing the tree
    def build(self, index=True):
        for (ns, sid), s in self.ss.items():
            d = self.raw / ns / f"session_{sid}"
            d.mkdir(parents=True, exist_ok=True)
            stream = X.STREAMS[ns]
            feed = ("PM:" if ns == "dev" else "PMB:") + SLUG
            lines = [envl(stream, feed, sid, o, dt, p) for o, (dt, p) in enumerate(sorted(s["msgs"]), 1)]
            s["chunks"] = [write_chunk(d, ns, stream, sid, H, 1, lines)] if lines else []
            n = s["n"] = max(1, len(lines))
            man = {"anchor_mono_ns": mono(s["start"]) + s["mono_shift"], "anchor_wall": T0 + s["start"], "clean": True}
            if s["stop"] is not None:
                fin = {"state": "closed", "dropped": {}, "unwritten": {}, "rejected_after_close": {}, "failures": {},
                       "pending": 0, "qsize": 0, "inflight": 0, "ordinal": n,
                       "accounting": {stream: {"in": n, "out": n, "closes": True}}, **s["final"]}
                man.update({"final_sink_status": fin, "stopped_wall": float(T0 + s["stop"]),
                            "clocks_at_stop": {"pairs_wall_mono_ns_perf_ns": [
                                [float(T0 + s["stop"]), mono(s["stop"]) + s["mono_shift"], 0]]}})
            (d / "session_manifest.json").write_text(json.dumps(man))
        self.write_seals()
        self.write_cov()
        self.write_boot()
        self.write_segments()
        if index:
            assert X.cmd_ledger(self.raw, self.mindex, self.seals, BT, TODAY) == 0
            X.cmd_run(self.raw, self.mindex, "a1", 100, 1200, INF)
            if (self.mindex / ".ledger" / "attempts" / "a1.json").exists():
                X.settle(self.mindex, "a1", 0, "success")

    def write_seals(self, ordinal_delta=0):
        for ns in ("dev", "second"):
            (self.seals / ns).mkdir(parents=True, exist_ok=True)
            ss = {}
            for (n2, sid), s in self.ss.items():
                if n2 != ns:
                    continue
                end = {"session_ends_in_day": True, "final_ordinal": s["n"] + ordinal_delta} \
                    if s["stop"] is not None else {"checked_by_next_seal": True}
                ss[sid] = {"session": sid, "status": "complete", "adjacency": {"ok": True, "session_starts_in_day": True},
                           "end": end, "chunks": [{k: c[k] for k in SEAL_KEYS} for c in s["chunks"]]}
            for day, sessions in (("20261014", {}), ("20261015", ss)):
                doc = {"day": day, "namespace": ns, "status": "complete", "sessions": sessions}
                (self.seals / ns / f"{day}.json").write_text(json.dumps(doc))

    def write_cov(self):
        self.cov.mkdir(parents=True, exist_ok=True)
        for ns in ("dev", "second"):
            for k in range(-U.LOOKBACK_H, 2):
                h, lo, hi = U.hour_add(H, k), 3600 * k, 3600 * (k + 1)
                sess = {}
                for (n2, sid), s in self.ss.items():
                    stop = s["stop"] if s["stop"] is not None else 7200
                    if n2 != ns or stop <= lo or s["start"] >= hi:
                        continue
                    eps = s["epochs"] if s["epochs"] is not None else [(s["start"] + 1, stop - 1)]
                    feed = {}
                    for i, (a, b) in enumerate(eps, 1):
                        if b < lo or a >= hi:
                            continue
                        feed[str(i)] = {"open_m": mono(a) if lo <= a < hi else None,
                                        "term_m": mono(b) if lo <= b < hi else None,
                                        "last_env_m": mono(min(b, hi - 1)), "m_missing": False}
                    fname = ("PM:" if ns == "dev" else "PMB:") + SLUG
                    sess[f"session_{sid}"] = {"status": self.cov_status.get((ns, sid, h), "ok"),
                                              "feeds": {fname: {"epochs": feed}}}
                (self.cov / f"coverage_{ns}_{h}.json").write_text(json.dumps({"namespace": ns, "hour": h,
                                                                             "sessions": sess}))

    def write_boot(self):
        self.boot.mkdir(parents=True, exist_ok=True)
        by: dict = {}
        for (ns, sid), s in self.ss.items():
            if s["attributed"]:
                unit = "recorder_v4" if ns == "dev" else "recorder_v4_aux"
                by.setdefault(s["boot"], {}).setdefault(unit, []).append(f"{ns}/session_{sid}")
        recs = []
        for i, (boot, units) in enumerate(sorted(by.items())):
            u = {n: ({"status": "observed", "pid": 10 + i, "start_ticks": 5, "sessions": sorted(units[n])}
                     if n in units else {"status": "inactive"}) for n in ("recorder_v4", "recorder_v4_aux")}
            recs.append({"format": 2, "generation": "0" * 32, "boot_id": boot, "t": float(T0), "m_ns": 1,
                         "reason": "change", "units": u})
        (self.boot / "session_boot_20261015.jsonl").write_text(
            "".join(json.dumps(r, sort_keys=True) + "\n" for r in recs))

    def write_segments(self):
        S = self.S[1]
        d = self.seg / f"session_{S}"
        d.mkdir(parents=True, exist_ok=True)
        recs = [{"feed": "PM:" + SLUG, "epoch": 1, "asset": a, "start": {"o": 1, "i": 0, "m": mono(onset - 5)},
                 "end": {"o": 2, "i": 0, "m": mono(end)}, "end_reason": "loss", "loss_onset_lower": {"o": 1,
                                                                                                    "m": mono(onset)}}
                for a, onset, end in self.loss]
        data = gzip.compress("".join(json.dumps(r) + "\n" for r in recs).encode(), mtime=0)
        sf = f"segments_{S}_{H}.segments.jsonl.gz"
        (d / sf).write_bytes(data)
        res = {"session": S, "hour": H, "status": "validated",
               "windows": [{"window_ts": W, "status": "validated", "slug": SLUG,
                            "mapped": {"m0": mono(900), "m1": mono(1800)},
                            "legs": [{"leg": "UP", "asset": UP}, {"leg": "DN", "asset": DN}]}],
               "segments_file": {"file": sf, "sha256": sha(data)}}
        self.result = d / f"segments_{S}_{H}.json"
        self.result.write_text(json.dumps(res))

    def run(self, transport=None, scratch=None):
        inp = U.Inputs(self.raw, self.mindex, self.cov, self.boot, self.seals, today=TODAY)
        return U.produce(self.result, self.out, inp, U.Reader(self.raw, transport, scratch))


def leg(doc, name="UP"):
    return next(L for L in doc["windows"][0]["legs"] if L["leg"] == name)


def discovery(w):
    return json.loads((w.out / f"session_{w.S[1]}" / ".discovery" / f"{H}.json").read_text())


@pytest.fixture
def w(tmp_path):
    wd = World(tmp_path)
    wd.S = wd.add("dev", -3600, 7200)
    wd.B = wd.add("second", -3599, 7200)
    return wd


# ------------------------------------------------------------------ the matching
def test_trades_seen_by_both_are_pairs_and_the_leg_is_covered(w):
    for i, dt in enumerate((1000, 1200, 1500)):
        w.both(dt, f"0x{i}")
    w.both(1300, "0xd", asset=DN)
    w.build()
    what, p, doc = w.run()
    up, dn = leg(doc, "UP"), leg(doc, "DN")
    assert what == "written" and p.name == f"union_{w.S[1]}_{H}_v1.json"
    assert (up["state"], up["counts"]) == ("covered", {"pair": 3, "main_only": 0, "backup_only": 0, "near_pairs": 0})
    assert (dn["state"], dn["counts"]["pair"]) == ("covered", 1)
    assert up["backup_sessions"] == [w.B[1]] and up["x_ns"] == 60 * 10 ** 9 and up["main_gaps"] == []
    assert doc["main_session"]["state"] == "complete" and doc["main_session"]["boot_id"] == BOOT
    assert {v["via"] for v in doc["reads"].values()} == {"box gz"}


def test_singles_and_near_pairs(w):
    w.msg(w.S, 1000, trade("0xa"))
    w.msg(w.B, 1100, trade("0xb"))
    w.both(1200, "0xc", lag=-3)                                    # the backup first
    w.both(1300, "0xe", lag=6)                                     # paired, more than DELTA/2 apart
    w.build()
    up = leg(w.run()[2])
    assert up["state"] == "covered"
    assert up["counts"] == {"pair": 2, "main_only": 1, "backup_only": 1, "near_pairs": 1}


def test_a_pair_belongs_to_the_window_of_its_first_receipt(w):
    w.both(899.5, "0xe", lag=1)                                    # first receipt before m0: not W's
    w.both(1799.5, "0xf", lag=1)                                   # first receipt before m1: W's
    w.msg(w.B, 900, trade("0xg"))                                  # exactly m0: W's
    w.build()
    assert leg(w.run()[2])["counts"] == {"pair": 1, "main_only": 0, "backup_only": 1, "near_pairs": 0}


def test_repeated_identities_follow_the_greedy(w):
    w.msg(w.S, 1000, trade("0xr"))
    w.msg(w.S, 1003, trade("0xr"))
    w.msg(w.B, 1001, trade("0xr"))
    w.build()
    up = leg(w.run()[2])
    assert up["counts"]["pair"] == 1 and up["counts"]["main_only"] == 1 and up["segments"] == 1


def test_a_chain_past_the_first_context_grows_it(w):
    for i in range(11):                                            # 1790 .. 1880, 9 s apart: open at X = 60 s
        w.both(1790 + 9 * i, "0xc", lag=0.1)
    w.build()
    up = leg(w.run()[2])
    assert (up["state"], up["x_ns"], up["counts"]["pair"]) == ("covered", 120 * 10 ** 9, 2)   # 1790 and 1799


def test_a_chain_longer_than_600_s_is_not_eligible(w):
    for i in range(71):
        w.msg(w.S, 1000 + 9 * i, trade("0xl"))
    w.build()
    up = leg(w.run()[2])
    assert up["state"] == "not_eligible" and "span more than 600 s" in up["reasons"][0]


def test_closure_between_backup_sessions_is_unknown(w):
    del w.ss[w.B]
    w.B = w.add("second", -3599, 1795)
    w.add("second", 1796, 7200, tag="cc")
    w.both(1790, "0xz", lag=0.1)
    w.build()
    up = leg(w.run()[2])
    assert up["state"] == "unknown" and "outside one backup session" in up["reasons"][0]


# ------------------------------------------------------------------ coverage
def test_the_backup_covers_a_main_gap(w):
    w.ss[w.S]["epochs"] = [(-3599, 1100), (1110, 7199)]
    w.build()
    up = leg(w.run()[2])
    assert up["state"] == "covered" and up["main_gaps"] == [[mono(1100), mono(1110)]] and up["residue"] == []


def test_gaps_of_both_at_once_are_a_residue(w):
    w.ss[w.S]["epochs"] = [(-3599, 1100), (1110, 7199)]
    w.ss[w.B]["epochs"] = [(-3598, 1105), (1108, 7199)]
    w.build()
    up = leg(w.run()[2])
    assert up["state"] == "not_eligible" and up["residue"] == [[mono(1105), mono(1108)]]


def test_a_loss_bracket_of_the_leg_is_a_main_gap(w):
    w.loss = [(UP, 1200, 1210)]
    w.ss[w.B]["epochs"] = [(-3598, 1205), (1207, 7199)]
    w.build()
    doc = w.run()[2]
    assert leg(doc, "UP")["state"] == "not_eligible" and leg(doc, "UP")["residue"] == [[mono(1205), mono(1207)]]
    assert leg(doc, "DN")["state"] == "covered"


def test_an_epoch_opened_before_the_lookback_is_unknown(w):
    del w.ss[w.S]
    w.S = w.add("dev", -5 * 3600, 7200)
    w.build()
    up = leg(w.run()[2])
    assert up["state"] == "unknown" and any("no open record back to" in r for r in up["reasons"])


def test_an_absent_coverage_file_is_unknown_and_a_new_version_follows(w):
    w.build()
    what, p1, doc = w.run()
    assert leg(doc)["state"] == "covered"
    assert w.run()[0] == "unchanged"
    (w.cov / f"coverage_dev_{U.hour_add(H, 1)}.json").unlink()
    what, p2, doc = w.run()
    assert what == "written" and p2.name.endswith("_v2.json") and doc["supersedes"]["file"] == p1.name
    assert leg(doc)["state"] == "unknown" and any("absent" in r for r in leg(doc)["reasons"])


def test_a_session_hour_that_is_not_ok_is_unknown(w):
    w.cov_status[("second", w.B[1], H)] = "partial"
    w.build()
    up = leg(w.run()[2])
    assert up["state"] == "unknown" and any("is partial" in r for r in up["reasons"])


# ------------------------------------------------------------------ the evidence of the sessions (#172)
def test_an_open_main_session_is_unknown(w):
    w.ss[w.S]["stop"] = None
    w.build()
    up = leg(w.run()[2])
    assert up["state"] == "unknown" and "no final status" in up["reasons"][0]


def test_an_unclean_final_sink_is_unknown(w):
    w.ss[w.S]["final"] = {"dropped": {"pm": 1}}
    w.build()
    up = leg(w.run()[2])
    assert up["state"] == "unknown" and "dropped not empty" in up["reasons"][0]


def test_an_end_ordinal_that_is_not_the_final_sinks_is_invalid(w):
    w.build()
    w.write_seals(ordinal_delta=5)
    up = leg(w.run()[2])
    assert up["state"] == "invalid" and "end ordinal" in up["reasons"][0]


def test_unindexed_chunks_are_unknown(w):
    w.both(1000, "0x1")
    w.build(index=False)
    up = leg(w.run()[2])
    assert up["state"] == "unknown" and "not indexed yet" in up["reasons"][0]


def test_a_gz_that_is_not_the_sealed_chunk_is_invalid(w):
    w.both(1000, "0x1")
    w.build()
    gz = w.raw / "dev" / f"session_{w.S[1]}" / w.ss[w.S]["chunks"][0]["gz"]
    gz.write_bytes(gzip.compress(gzip.decompress(gz.read_bytes()), mtime=1))
    up = leg(w.run()[2])
    assert up["state"] == "invalid" and "not the sealed chunk" in up["reasons"][0]


def test_a_payload_that_does_not_parse_is_invalid_but_the_heartbeat_reply_is_not(w):
    w.both(1000, "0x1")
    w.msg(w.S, 1001, "PONG")
    w.build()
    assert leg(w.run()[2])["state"] == "covered"


def test_a_malformed_payload_is_invalid(w):
    w.both(1000, "0x1")
    w.msg(w.S, 1001, "not json {")
    w.build()
    up = leg(w.run()[2])
    assert up["state"] == "invalid" and "does not parse" in up["reasons"][0]


def test_a_backup_of_another_boot_is_excluded_and_its_absence_closes_nothing(w):
    w.ss[w.B]["boot"] = OTHER
    w.both(1000, "0x1")
    w.build()
    doc = w.run()[2]
    up = leg(doc)
    assert "excluded_sessions" not in up and up["backup_sessions"] == []                 # #179r1: not digested
    assert up["state"] == "unknown" and "outside one backup session" in up["reasons"][0]   # #171 R1
    assert doc["bound"]["listing:second"] == [] and f"session_boot:second/session_{w.B[1]}" not in doc["bound"]
    assert discovery(w)["dropped"][w.B[1]]["class"] == f"excluded (boot {OTHER})"


def test_an_unattributed_backup_is_unknown(w):
    w.ss[w.B]["attributed"] = False
    w.build()
    up = leg(w.run()[2])
    assert up["state"] == "unknown" and "not attributed" in up["reasons"][0]


# #173 r1: spans on each session's own clock, no wall time (R1-R3)
def test_an_unattributed_session_whose_own_span_misses_the_context_is_set_aside(w):
    w.add("second", -90000, -86000, tag="dd", attributed=False)    # its span lies wholly before the context
    w.add("second", -80000, -76000, tag="ee", attributed=False, mono_shift=86000 * 10 ** 9)   # wholly after it
    w.both(1000, "0x1")
    w.build()
    up = leg(w.run()[2])
    assert up["state"] == "covered" and up["set_aside"]["before_stop"] == 1 and "after" not in up["set_aside"]
    assert discovery(w)["dropped"][f"{T0 - 80000}_ee"]["class"] == "after"              # #179r1


def test_an_unattributed_session_whose_own_span_reaches_the_context_is_unknown(w):
    w.add("second", -90000, -86000, tag="dd", attributed=False, mono_shift=90000 * 10 ** 9)   # its clock overlaps W's
    w.build()
    up = leg(w.run()[2])
    assert up["state"] == "unknown" and "may reach the context and is not attributed" in up["reasons"][0]


def test_an_attributed_session_is_selected_by_its_monotonic_span_whatever_its_wall_time(w):
    del w.ss[w.B]
    w.B = w.add("second", -40000, -3000, mono_shift=10200 * 10 ** 9)   # wall stop long before W; mono through W
    w.both(1000, "0x1")
    w.build()
    up = leg(w.run()[2])
    assert up["backup_sessions"] == [w.B[1]] and up["counts"]["pair"] == 1


def test_a_session_without_a_final_status_is_bounded_by_the_next_anchor_of_s_boot(w):
    w.add("second", -7000, None, tag="cc", attributed=False)       # crashed long before W; B's anchor is the next
    w.build()
    up = leg(w.run()[2])
    assert up["state"] == "covered" and up["set_aside"]["before_next_anchor"] == {
        f"{T0 - 7000}_cc": f"before (anchor of {w.B[1]})"}


def test_without_a_later_anchor_of_s_boot_a_session_without_a_final_status_is_unknown(w):
    w.add("second", -1000, None, tag="cc", attributed=False)       # B's anchor (-3599) is earlier: no bound
    w.build()
    up = leg(w.run()[2])
    assert up["state"] == "unknown" and "may reach the context" in up["reasons"][0]


def test_a_later_anchor_whose_session_id_is_older_still_bounds(w):
    del w.ss[w.B]
    w.B = w.add("second", 200, 7200)
    w.add("second", -1000, None, tag="cc", attributed=False)       # crashed
    w.add("second", -2000, -1400, tag="dd", mono_shift=1500 * 10 ** 9)   # older id, anchor at -500 (after cc's)
    w.both(1000, "0x1")
    w.build()
    up = leg(w.run()[2])
    assert up["state"] == "covered" and up["set_aside"]["before_next_anchor"] == {
        f"{T0 - 1000}_cc": f"before (anchor of {T0 - 2000}_dd)"}


def test_a_late_anchor_does_not_bound_a_session_that_may_reach_the_window(w):
    w.ss[w.B]["stop"] = None                                       # crashed; the next anchor of S's boot is after W
    w.add("second", 3000, 7200, tag="cc")
    w.build()
    up = leg(w.run()[2])
    assert up["state"] == "unknown" and "no final status" in up["reasons"][0]


# ------------------------------------------------------------------ reads, versions, the runner
def test_a_compacted_backup_chunk_is_read_by_its_verified_rebuild(w, monkeypatch):
    for i, dt in enumerate((1000, 1200)):
        w.both(dt, f"0x{i}", lag=0.05)
    w.build()
    monkeypatch.setattr(P, "free_bytes", lambda p: 10 ** 13)
    assert P.compact(str(w.raw), emit=lambda x: None)["done"] == 1
    sd = w.raw / "second" / f"session_{w.B[1]}"
    gz = sd / w.ss[w.B]["chunks"][0]["gz"]
    gz.unlink()
    Path(str(gz).replace(".jsonl.gz", ".manifest.json")).unlink()
    doc = w.run()[2]
    assert leg(doc)["counts"]["pair"] == 2
    assert doc["reads"][f"second/session_{w.B[1]}/pmb_{H}_001"]["via"] == "box rebuild"


def test_a_main_chunk_that_left_the_box_is_read_from_drive(w, monkeypatch):
    w.both(1000, "0x1")
    w.build()
    sd = w.raw / "dev" / f"session_{w.S[1]}"
    dst = w.drive / "dev" / sd.name
    dst.mkdir(parents=True)
    gz = sd / w.ss[w.S]["chunks"][0]["gz"]
    gz.replace(dst / gz.name)
    monkeypatch.setattr(X, "RESERVE_B", 0)
    doc = w.run(LocalDrive(w.drive), X.Scratch(w.out, "t1"))[2]
    assert leg(doc)["state"] == "covered" and leg(doc)["counts"]["pair"] == 1
    assert doc["reads"][f"dev/session_{w.S[1]}/pm_{H}_001"]["via"] == "drive gz"


def test_a_chunk_on_neither_the_box_nor_drive_is_unknown(w):
    w.both(1000, "0x1")
    w.build()
    (w.raw / "dev" / f"session_{w.S[1]}" / w.ss[w.S]["chunks"][0]["gz"]).unlink()
    up = leg(w.run()[2])
    assert up["state"] == "unknown" and "could not be read" in up["reasons"][0]


def mk_for(w):
    def mk(cache=None):
        return (U.Inputs(w.raw, w.mindex, w.cov, w.boot, w.seals, today=TODAY, cache=cache), U.Reader(w.raw))
    return mk


def attempt(w):
    return json.loads(U.attempt_file(w.out, w.S[1], H).read_text())


def test_the_runner_skips_settled_results(w, capsys):
    w.both(1000, "0x1")
    w.build()
    assert U.cmd_run(w.seg, w.out, mk_for(w), 4, INF) == 0
    d = w.out / f"session_{w.S[1]}"
    assert [p.name for p in d.glob("union_*.json")] == [f"union_{w.S[1]}_{H}_v1.json"]
    assert U.settled(d / f"union_{w.S[1]}_{H}_v1.json", mk_for(w)()[0])
    capsys.readouterr()
    assert U.cmd_run(w.seg, w.out, mk_for(w), 4, INF) == 0
    assert capsys.readouterr().out == "" and len(list(d.glob("union_*.json"))) == 1


def test_an_unchanged_result_that_read_chunks_backs_off_one_blocked_before_reading_does_not(w, monkeypatch):
    w.ss[w.B]["attributed"] = False                                # unknown before any chunk is read
    w.both(1000, "0x1")
    w.build()
    U.cmd_run(w.seg, w.out, mk_for(w), 4, INF)
    a = attempt(w)
    assert (a["outcome"], a["read_chunks"], a["streak"]) == ("written", False, 0) and a["next_due"] <= time.time()
    U.cmd_run(w.seg, w.out, mk_for(w), 4, INF)
    a = attempt(w)
    assert (a["outcome"], a["streak"], a["attempts"]) == ("unchanged", 0, 2)          # due again at the next run
    w.ss[w.B]["attributed"] = True
    w.ss[w.B]["epochs"] = [(-3598, 1105)]                          # read, then unknown: an epoch without its end hour
    w.cov_status[("second", w.B[1], U.hour_add(H, 1))] = "partial"
    w.write_boot()
    w.write_cov()
    U.cmd_run(w.seg, w.out, mk_for(w), 4, INF)
    U.cmd_run(w.seg, w.out, mk_for(w), 4, INF)                     # not due: nothing new
    a = attempt(w)
    assert (a["outcome"], a["read_chunks"], a["attempts"]) == ("written", True, 3)
    monkeypatch.setattr(U.time, "time", lambda: a["next_due"] + 1)
    U.cmd_run(w.seg, w.out, mk_for(w), 4, INF)
    a2 = attempt(w)
    assert (a2["outcome"], a2["streak"]) == ("unchanged", 1)
    assert a2["next_due"] == pytest.approx(a["next_due"] + 1 + U.RETRY_S, abs=1)



def test_a_result_that_raises_is_recorded_and_the_others_still_run(w):
    w.both(1000, "0x1")
    w.build()
    bad = w.seg / "session_1792000000_ee"
    bad.mkdir()
    (bad / f"segments_1792000000_ee_{U.hour_add(H, -30)}.json").write_text("{not json")
    assert U.cmd_run(w.seg, w.out, mk_for(w), 4, INF) == 2
    e = json.loads(U.attempt_file(w.out, "1792000000_ee", U.hour_add(H, -30)).read_text())
    assert e["outcome"] == "error" and e["next_due"] > time.time() + U.ERROR_RETRY_S - 5
    assert (w.out / f"session_{w.S[1]}" / f"union_{w.S[1]}_{H}_v1.json").exists()


def test_a_run_killed_inside_a_result_leaves_a_backed_off_marker(w, monkeypatch):
    w.both(1000, "0x1")
    w.build()

    def killed(*a, **k):
        raise KeyboardInterrupt                                    # not caught by the runner: like SIGKILL
    monkeypatch.setattr(U, "produce", killed)
    with pytest.raises(KeyboardInterrupt):
        U.cmd_run(w.seg, w.out, mk_for(w), 4, INF)
    a = attempt(w)
    assert (a["outcome"], a["streak"]) == ("started", 1) and a["next_due"] > time.time() + U.ERROR_RETRY_S - 5
    monkeypatch.undo()
    U.cmd_run(w.seg, w.out, mk_for(w), 4, INF)                     # not due: the others would run first
    assert attempt(w)["outcome"] == "started"
    monkeypatch.setattr(U.time, "time", lambda: a["next_due"] + 1)
    U.cmd_run(w.seg, w.out, mk_for(w), 4, INF)
    b = attempt(w)
    assert (b["outcome"], b["streak"], b["attempts"]) == ("written", 0, 2)


def test_malformed_session_boot_evidence_is_invalid(w):
    w.build()
    with open(w.boot / "session_boot_20261015.jsonl", "a") as fh:
        fh.write('{"format": 2}\n')
    up = leg(w.run()[2])
    assert up["state"] == "invalid" and "session_boot" in up["reasons"][0]


def test_bound_inputs_cover_the_evidence(w):
    w.both(1000, "0x1")
    w.build()
    b = w.run()[2]["bound"]
    keys = list(b)
    assert any(k.endswith("20261015.json") for k in keys) and any(k.endswith("session_manifest.json") for k in keys)
    assert b[f"mindex_record:dev/session_{w.S[1]}/pm_{H}_001"] == "written"
    assert b[f"session_boot:dev/session_{w.S[1]}"]["boot_id"] == BOOT
    assert any("coverage_second_" in k for k in keys) and any(k.endswith(".segments.jsonl.gz") for k in keys)


# ------------------------------------------------------------------ #173 R4: revalidation before a skip
def versions(w):
    return sorted(p.name for p in (w.out / f"session_{w.S[1]}").glob("union_*.json"))


def settled_once(w):
    w.both(1000, "0x1")
    w.build()
    U.cmd_run(w.seg, w.out, mk_for(w), 4, INF)
    assert versions(w) == [f"union_{w.S[1]}_{H}_v1.json"]


def test_a_changed_coverage_file_makes_a_settled_result_due(w):
    settled_once(w)
    f = w.cov / f"coverage_second_{H}.json"
    f.write_text(f.read_text().replace('"namespace"', '"note": "rewritten", "namespace"'))
    U.cmd_run(w.seg, w.out, mk_for(w), 4, INF)
    assert versions(w)[-1] == f"union_{w.S[1]}_{H}_v2.json"


def test_appended_conflicting_boot_evidence_makes_a_settled_result_invalid(w):
    settled_once(w)
    rec = {"format": 2, "generation": "0" * 32, "boot_id": OTHER, "t": float(T0), "m_ns": 2, "reason": "change",
           "units": {"recorder_v4": {"status": "observed", "pid": 99, "start_ticks": 5,
                                     "sessions": [f"dev/session_{w.S[1]}"]},
                     "recorder_v4_aux": {"status": "inactive"}}}
    with open(w.boot / "session_boot_20261015.jsonl", "a") as fh:
        fh.write(json.dumps(rec, sort_keys=True) + "\n")
    U.cmd_run(w.seg, w.out, mk_for(w), 4, INF)
    doc = json.loads((w.out / f"session_{w.S[1]}" / versions(w)[-1]).read_text())
    assert versions(w)[-1].endswith("_v2.json") and leg(doc)["state"] == "invalid"


def test_an_empty_result_is_never_settled_and_its_population_is_picked_up(w):
    w.both(1000, "0x1")
    w.build()
    res = json.loads(w.result.read_text())
    w.result.write_text(json.dumps({**res, "windows": []}))
    U.cmd_run(w.seg, w.out, mk_for(w), 4, INF)
    assert not U.decided(json.loads((w.out / f"session_{w.S[1]}" / versions(w)[-1]).read_text()))
    w.result.write_text(json.dumps(res))
    U.cmd_run(w.seg, w.out, mk_for(w), 4, INF)
    doc = json.loads((w.out / f"session_{w.S[1]}" / versions(w)[-1]).read_text())
    assert versions(w)[-1].endswith("_v2.json") and leg(doc)["state"] == "covered"


def test_an_unreadable_prior_output_is_superseded_and_the_run_goes_on(w):
    settled_once(w)
    (w.out / f"session_{w.S[1]}" / f"union_{w.S[1]}_{H}_v1.json").write_text("{broken")
    other = w.seg / "session_1792000000_ee"
    other.mkdir()
    (other / f"segments_1792000000_ee_{U.hour_add(H, 30)}.json").write_text(
        json.dumps({"session": "1792000000_ee", "hour": U.hour_add(H, 30), "windows": []}))
    U.cmd_run(w.seg, w.out, mk_for(w), 4, INF)
    assert versions(w)[-1].endswith("_v2.json")
    assert json.loads(U.attempt_file(w.out, "1792000000_ee", U.hour_add(H, 30)).read_text())["outcome"] == "written"


def test_a_new_session_does_not_unsettle_a_lost_one_does(w):
    settled_once(w)
    late = w.raw / "second" / f"session_{T0 + 90000}_ff"
    late.mkdir()
    (late / "session_manifest.json").write_text(json.dumps({"anchor_mono_ns": mono(90000)}))
    assert U.settled(w.out / f"session_{w.S[1]}" / f"union_{w.S[1]}_{H}_v1.json", mk_for(w)()[0])
    for f in (w.raw / "second" / f"session_{w.B[1]}").iterdir():
        f.unlink()
    (w.raw / "second" / f"session_{w.B[1]}").rmdir()
    doc = json.loads((w.seals / "second" / "20261015.json").read_text())
    doc["sessions"].pop(w.B[1])
    (w.seals / "second" / "20261015.json").write_text(json.dumps(doc))
    assert not U.settled(w.out / f"session_{w.S[1]}" / f"union_{w.S[1]}_{H}_v1.json", mk_for(w)()[0])


# ------------------------------------------------------------------ #173 R5: a changed result is published
def test_a_restored_chunk_publishes_a_superseding_covered_result(w):
    w.both(1000, "0x1")
    w.build()
    gz = w.raw / "dev" / f"session_{w.S[1]}" / w.ss[w.S]["chunks"][0]["gz"]
    keep = gz.read_bytes()
    gz.unlink()
    what, p1, doc = w.run()
    assert leg(doc)["state"] == "unknown" and doc["bound"][f"unavailable:dev/session_{w.S[1]}/pm_{H}_001"] == {
        gz.name: False}
    gz.write_bytes(keep)
    what, p2, doc = w.run()
    assert (what, p2.name, leg(doc)["state"]) == ("written", f"union_{w.S[1]}_{H}_v2.json", "covered")


def test_a_detected_mismatch_supersedes_a_covered_result(w):
    w.both(1000, "0x1")
    w.build()
    assert leg(w.run()[2])["state"] == "covered"
    gz = w.raw / "dev" / f"session_{w.S[1]}" / w.ss[w.S]["chunks"][0]["gz"]
    gz.write_bytes(gzip.compress(gzip.decompress(gz.read_bytes()), mtime=1))
    what, p2, doc = w.run()
    assert (what, p2.name, leg(doc)["state"]) == ("written", f"union_{w.S[1]}_{H}_v2.json", "invalid")
    assert doc["reads"][f"dev/session_{w.S[1]}/pm_{H}_001"]["error"].startswith("mismatch")


# ------------------------------------------------------------------ #173r1 R4a: a session newly in the listing
def test_a_restored_historical_session_that_may_reach_the_context_unsettles_a_result(w):
    settled_once(w)
    old = w.raw / "second" / f"session_{T0 - 50000}_cc"           # an old id, restored; its own span reaches W
    old.mkdir()
    (old / "session_manifest.json").write_text(json.dumps({"anchor_mono_ns": mono(-3000)}))
    U.cmd_run(w.seg, w.out, mk_for(w), 4, INF)
    doc = json.loads((w.out / f"session_{w.S[1]}" / versions(w)[-1]).read_text())
    assert versions(w)[-1].endswith("_v2.json") and leg(doc)["state"] == "unknown"


def test_a_newly_available_seal_naming_a_session_unsettles_a_result(w):
    settled_once(w)
    doc = json.loads((w.seals / "second" / "20261014.json").read_text())
    doc["sessions"] = {f"{T0 - 60000}_dd": {"session": f"{T0 - 60000}_dd", "status": "complete", "chunks": []}}
    (w.seals / "second" / "20261014.json").write_text(json.dumps(doc))
    U.cmd_run(w.seg, w.out, mk_for(w), 4, INF)
    d2 = json.loads((w.out / f"session_{w.S[1]}" / versions(w)[-1]).read_text())
    assert versions(w)[-1].endswith("_v2.json") and leg(d2)["state"] == "unknown"
    assert any("no session manifest" in r for r in leg(d2)["reasons"])


# ------------------------------------------------------------------ #173r1 R4b: the files behind a failed rebuild
def compacted(w, monkeypatch):
    for i, dt in enumerate((1000, 1200)):
        w.both(dt, f"0x{i}", lag=0.05)
    w.build()
    monkeypatch.setattr(P, "free_bytes", lambda p: 10 ** 13)
    assert P.compact(str(w.raw), emit=lambda x: None)["done"] == 1
    sd = w.raw / "second" / f"session_{w.B[1]}"
    gz = sd / w.ss[w.B]["chunks"][0]["gz"]
    gz.unlink()
    Path(str(gz).replace(".jsonl.gz", ".manifest.json")).unlink()
    return sd / gz.name.replace(".jsonl.gz", ".ref.gz")


def test_a_repaired_reference_body_publishes_covered(w, monkeypatch):
    body = compacted(w, monkeypatch)
    keep = body.read_bytes()
    body.write_bytes(keep[:-1] + bytes([keep[-1] ^ 1]))
    U.cmd_run(w.seg, w.out, mk_for(w), 4, INF)
    d1 = json.loads((w.out / f"session_{w.S[1]}" / versions(w)[-1]).read_text())
    assert leg(d1)["state"] == "invalid" and d1["bound"][f"bytes:{body}"] is not None
    wit = w.raw / "dev" / f"session_{w.S[1]}" / w.ss[w.S]["chunks"][0]["gz"]
    assert f"bytes:{wit}" in d1["bound"]                            # the witness is bound too
    body.write_bytes(keep)
    U.cmd_run(w.seg, w.out, mk_for(w), 4, INF)
    d2 = json.loads((w.out / f"session_{w.S[1]}" / versions(w)[-1]).read_text())
    assert versions(w)[-1].endswith("_v2.json") and leg(d2)["state"] == "covered"


def test_a_mismatch_in_a_drive_copy_is_retried_on_the_backoff_not_settled(w, monkeypatch):
    w.both(1000, "0x1")
    w.build()
    sd = w.raw / "dev" / f"session_{w.S[1]}"
    dst = w.drive / "dev" / sd.name
    dst.mkdir(parents=True)
    gz = sd / w.ss[w.S]["chunks"][0]["gz"]
    (dst / gz.name).write_bytes(gzip.compress(gzip.decompress(gz.read_bytes()), mtime=1))
    gz.unlink()
    monkeypatch.setattr(X, "RESERVE_B", 0)

    def mk(cache=None):
        return (U.Inputs(w.raw, w.mindex, w.cov, w.boot, w.seals, today=TODAY, cache=cache),
                U.Reader(w.raw, LocalDrive(w.drive), X.Scratch(w.out, "t1")))
    U.cmd_run(w.seg, w.out, mk, 4, INF)
    last = w.out / f"session_{w.S[1]}" / versions(w)[-1]
    d1 = json.loads(last.read_text())
    assert leg(d1)["state"] == "invalid" and f"retry:dev/session_{w.S[1]}/pm_{H}_001" in d1["bound"]
    assert not U.settled(last, mk()[0])
    assert attempt(w)["next_due"] > time.time() + U.ERROR_RETRY_S - 5   # read and changed: 1 h, then the backoff


# ------------------------------------------------------------------ #174 L6: leg_tape for the reader
def tape(w, leg_name="UP"):
    inp = U.Inputs(w.raw, w.mindex, w.cov, w.boot, w.seals, today=TODAY)
    return U.leg_tape(w.result, inp, U.Reader(w.raw), W, leg_name)


def test_leg_tape_reproduces_the_record_and_gives_each_output_with_both_receipts(w):
    w.both(1000, "0xa", lag=0.5)
    w.both(1200, "0xb", lag=-2)
    w.msg(w.S, 1300, trade("0xc"))
    w.build()
    doc = w.run()[2]
    t = tape(w)
    assert t["leg"] == leg(doc) and t["tool_sha256"] == doc["tool_sha256"]
    assert t["binding"] == {"session": w.S[1], "hour": H, "window_ts": W, "m0": mono(900), "m1": mono(1800),
                            "slug": SLUG, "feeds": [f"PM:{SLUG}", f"PMB:{SLUG}"], "leg": "UP", "asset": UP,
                            "segments_result_sha256": doc["bound"][f"file:{w.result}"]}
    o = t["outputs"]
    assert [(x["kind"], x["event"]["transaction_hash"]) for x in o] == [("pair", "0xa"), ("pair", "0xb"),
                                                                        ("main_only", "0xc")]
    assert (o[0]["m"], o[0]["m_main"], o[0]["m_backup"]) == (mono(1000), mono(1000), mono(1000.5))
    assert (o[1]["m"], o[1]["m_main"], o[1]["m_backup"]) == (mono(1198), mono(1200), mono(1198))
    assert (o[2]["m_main"], o[2]["m_backup"]) == (mono(1300), None)
    ref = [(x["m"], x["kind"], x["identity_sha256"]) for x in o]
    assert hashlib.sha256("".join(f"{a} {b} {c}\n" for a, b, c in ref).encode()).hexdigest() == \
        leg(doc)["outputs_sha256"]


def test_leg_tape_keeps_the_main_session_gate(w):
    w.ss[w.S]["stop"] = None
    w.both(1000, "0xa")
    w.build()
    t = tape(w)
    assert t["leg"]["state"] == "unknown" and t["outputs"] is None


def test_leg_tape_refuses_a_window_or_leg_the_result_lacks(w):
    w.build()
    inp = U.Inputs(w.raw, w.mindex, w.cov, w.boot, w.seals, today=TODAY)
    with pytest.raises(ValueError):
        U.leg_tape(w.result, inp, U.Reader(w.raw), W + 900, "UP")
    with pytest.raises(ValueError):
        U.leg_tape(w.result, inp, U.Reader(w.raw), W, "XX")


# ------------------------------------------------------------------ #173r2 note: a witness-only repair
def test_a_repaired_witness_that_only_the_rebuild_reads_publishes_covered(w, monkeypatch):
    s0 = w.add("dev", -3500, 7000, tag="a0")                       # another main session: a witness, never read
    w.msg(s0, 1100, trade("0xw"))
    for i, dt in enumerate((1000, 1200)):
        w.both(dt, f"0x{i}", lag=0.05)
    w.build()
    monkeypatch.setattr(P, "free_bytes", lambda p: 10 ** 13)
    assert P.compact(str(w.raw), emit=lambda x: None)["done"] == 1
    sd = w.raw / "second" / f"session_{w.B[1]}"
    gz = sd / w.ss[w.B]["chunks"][0]["gz"]
    rm = json.loads((sd / gz.name.replace(".jsonl.gz", ".ref.manifest.json")).read_text())
    assert {x["session"] for x in rm["witnesses"]} == {f"session_{w.S[1]}", f"session_{s0[1]}"}
    gz.unlink()
    Path(str(gz).replace(".jsonl.gz", ".manifest.json")).unlink()
    wit = w.raw / "dev" / f"session_{s0[1]}" / w.ss[s0]["chunks"][0]["gz"]
    keep = wit.read_bytes()
    wit.write_bytes(gzip.compress(gzip.decompress(keep), mtime=1))
    U.cmd_run(w.seg, w.out, mk_for(w), 4, INF)
    d1 = json.loads((w.out / f"session_{w.S[1]}" / versions(w)[-1]).read_text())
    assert leg(d1)["state"] == "invalid" and "witness" in leg(d1)["reasons"][0] and f"bytes:{wit}" in d1["bound"]
    wit.write_bytes(keep)
    U.cmd_run(w.seg, w.out, mk_for(w), 4, INF)
    d2 = json.loads((w.out / f"session_{w.S[1]}" / versions(w)[-1]).read_text())
    assert versions(w)[-1].endswith("_v2.json") and leg(d2)["state"] == "covered"


# ------------------------------------------------------------------ #179r1 F1: context-relevant dependencies
def undecided(w):
    """A result with an `unknown` leg: a closed, unattributed backup session that reaches the context."""
    w.add("second", -1000, 7200, tag="cc", attributed=False)
    w.both(1000, "0x1")
    w.build()
    what, p, doc = w.run()
    assert leg(doc)["state"] == "unknown" and not U.decided(doc)
    return p, doc


def later_session(w, tag, start, boot=None):
    d = w.raw / "second" / f"session_{T0 + start}_{tag}"
    d.mkdir()
    (d / "session_manifest.json").write_text(json.dumps({"anchor_mono_ns": mono(start), "anchor_wall": T0 + start}))
    if boot:
        rec = {"format": 2, "generation": "0" * 32, "boot_id": boot, "t": float(T0 + start), "m_ns": 3,
               "reason": "change", "units": {"recorder_v4": {"status": "inactive"},
                                             "recorder_v4_aux": {"status": "observed", "pid": 77, "start_ticks": 9,
                                                                 "sessions": [f"second/session_{T0 + start}_{tag}"]}}}
        with open(w.boot / "session_boot_20261015.jsonl", "a") as fh:
            fh.write(json.dumps(rec, sort_keys=True) + "\n")
    return d


def test_an_undecided_result_keeps_both_digests_when_only_never_needed_evidence_appears(w):
    p1, d1 = undecided(w)
    later_session(w, "ff", 90000)                                  # after S's stop on S's clock
    later_session(w, "ab", 95000, boot=OTHER)                      # attributed to another boot (hex tags only)
    (w.seals / "second" / "20261016.json").write_text(json.dumps(   # a new seal day, read for discovery only
        {"day": "20261016", "namespace": "second", "status": "complete", "sessions": {}}))
    what, p2, d2 = w.run()
    assert (what, p2.name) == ("unchanged", p1.name)
    assert (d2["dependency_digest"], d2["result_digest"]) == (d1["dependency_digest"], d1["result_digest"])
    dropped = discovery(w)["dropped"]
    assert dropped[f"{T0 + 90000}_ff"]["class"] == "after"
    assert dropped[f"{T0 + 95000}_ab"]["class"] == f"excluded (boot {OTHER})"
    assert not any("20261016" in k for k in d2["bound"])


def test_the_runner_recomputes_an_undecided_hour_on_its_backoff_without_a_new_version(w, monkeypatch):
    undecided(w)
    U.cmd_run(w.seg, w.out, mk_for(w), 4, INF)
    later_session(w, "ff", 90000)
    monkeypatch.setattr(U, "next_due", lambda *a: 0.0)              # the backoff is due
    U.cmd_run(w.seg, w.out, mk_for(w), 4, INF)
    assert versions(w) == [f"union_{w.S[1]}_{H}_v1.json"] and attempt(w)["outcome"] == "unchanged"


def test_a_later_session_that_becomes_relevant_invalidates_and_recomputes(w):
    p1, d1 = undecided(w)
    d = later_session(w, "ff", 90000)
    assert U.revalidate(d1["bound"], mk_for(w)()[0], d1) is None
    (d / "session_manifest.json").write_text(json.dumps({"anchor_mono_ns": mono(1000), "anchor_wall": T0 + 90000}))
    assert U.revalidate(d1["bound"], mk_for(w)()[0], d1) == "listing:second"
    what, p2, d2 = w.run()
    assert what == "written" and p2.name.endswith("_v2.json") and f"{T0 + 90000}_ff" in d2["bound"]["listing:second"]


def test_a_changed_anchor_session_and_a_boot_conflict_invalidate(w):
    w.add("second", -7000, None, tag="cc", attributed=False)       # crashed; bounded by B's anchor
    w.both(1000, "0x1")
    w.build()
    d1 = w.run()[2]
    mf = w.raw / "second" / f"session_{w.B[1]}" / "session_manifest.json"
    assert f"file:{mf}" in d1["bound"] and f"{T0 - 7000}_cc" in d1["bound"]["listing:second"]
    m = json.loads(mf.read_text())
    m["note"] = "changed"
    mf.write_text(json.dumps(m))
    assert U.revalidate(d1["bound"], mk_for(w)()[0], d1) == f"file:{mf}"
    m.pop("note")
    mf.write_text(json.dumps(m))
    assert U.revalidate(d1["bound"], mk_for(w)()[0], d1) is None
    rec = {"format": 2, "generation": "0" * 32, "boot_id": OTHER, "t": float(T0), "m_ns": 2, "reason": "change",
           "units": {"recorder_v4": {"status": "observed", "pid": 99, "start_ticks": 5,
                                     "sessions": [f"dev/session_{w.S[1]}"]}, "recorder_v4_aux": {"status": "inactive"}}}
    with open(w.boot / "session_boot_20261015.jsonl", "a") as fh:
        fh.write(json.dumps(rec, sort_keys=True) + "\n")
    assert U.revalidate(d1["bound"], mk_for(w)()[0], d1) is not None


def test_an_empty_retained_listing_still_lists_afresh(w):
    w.ss[w.B]["boot"] = OTHER                                      # the only backup is of another boot
    w.both(1000, "0x1")
    w.build()
    d1 = w.run()[2]
    assert d1["bound"]["listing:second"] == []
    assert U.revalidate(d1["bound"], mk_for(w)()[0], d1) is None
    late = later_session(w, "ac", 1000)                            # unattributed, reaching the context
    assert late.is_dir() and U.revalidate(d1["bound"], mk_for(w)()[0], d1) == "listing:second"


def test_a_removed_needed_session_invalidates(w):
    w.both(1000, "0x1")
    w.build()
    d1 = w.run()[2]
    assert w.B[1] in d1["bound"]["listing:second"]
    for f in (w.raw / "second" / f"session_{w.B[1]}").iterdir():
        f.unlink()
    (w.raw / "second" / f"session_{w.B[1]}").rmdir()
    doc = json.loads((w.seals / "second" / "20261015.json").read_text())
    doc["sessions"].pop(w.B[1])
    (w.seals / "second" / "20261015.json").write_text(json.dumps(doc))
    assert U.revalidate(d1["bound"], mk_for(w)()[0], d1) is not None          # its manifest key or the listing


def test_leg_tape_and_the_producer_give_the_same_shaped_leg(w):
    w.both(1000, "0x1")
    w.build()
    later_session(w, "ff", 90000)
    doc = w.run()[2]
    lt = U.leg_tape(w.result, mk_for(w)()[0], U.Reader(w.raw), W, "UP")
    assert lt["leg"] == leg(doc) and "excluded_sessions" not in lt["leg"]
