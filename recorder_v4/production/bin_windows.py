"""bin_windows.py -- per-window Binance trade-id evidence for the receive-time tape `binance_trades`
(DESIGN_RESEARCH_READY.md H4, design approved at #150r1 / #150r2).

For one validated segments result of the main session S and hour H, per 15-minute window W with its mapped
monotonic range [m0, m1) (the segments gate's validated UTC-to-m mapping):
  - the BTCUSDT trade events S received with m0 <= m < m1 (feed BIN_TRADE, kind msg, payload e "trade", s
    "BTCUSDT", integer trade id t and trade time T): first and last id, count, unique ids, duplicates in W, and the
    missing id ranges between first and last (contiguous when there are none);
  - the predecessor witness: id first - 1 received by S at some m < m0; the successor witness: id last + 1 received
    by S at some m >= m1 (read from the neighbouring hours' chunks too);
  - conflicts: an id of W or of either edge witness received twice with different payloads anywhere in the read
    range (#153 R1); malformed evidence: every line is parsed (#153 R3) -- an unparseable line, or a BIN_TRADE msg
    without an exact integer m, cannot be placed in time and makes every window `invalid`; a BIN_TRADE msg in W
    whose payload is not a valid BTCUSDT trade makes W `invalid`;
  - the delay t - T in ms (p50, p99, max; descriptive, never used).
Trade-id semantics (Binance spot trade stream): one id per trade, consecutive per symbol, never reused.  The tool
checks the symbol and the event type of every message it counts.
Inputs: S's spot chunks of hours H-1, H and H+1 (each verified against its manifest: gz sha256, raw sha256 and line
count, before it is read), and the segments result (its sha256 is bound).  H-1 or H+1 chunks absent because S
started or ended in H only remove witnesses (a true no_predecessor / no_successor).  Absent where S should have them
(H-1 although S started before H; H+1 although later hours exist), the affected witness is `unknown`.  H without any
spot file writes nothing (exit 4: absent evidence, C3 unknown).  A chunk that does not verify, a failure or recovery
artefact, an unreadable manifest, or an incomplete H makes every window `invalid`.  An open part of H or H+1 means
"not ready" (exit 3; the hour is retried later).
Window status, C3 precedence (#150r1 note): `invalid` (a verification problem, or a malformed message in W),
`unknown` (W not mapped), else `not_eligible` with the failed predicate (empty, gap, no_predecessor, no_successor,
conflict), else `contiguous`.  The label producer applies the predicate; this file is its evidence (C5 key).
Output: OUT_DIR/bin_windows_<session>_<H>.json, written once (temporary file, fsync, hard link), with the binding: the
session, the segments result (file, sha256), every chunk read (file, gz sha256, manifest sha256), this tool's sha256.
Usage: bin_windows.py RAW_NS_DIR SEGMENTS_RESULT OUT_DIR
A file that vanishes while it is listed or read (the raw sync's cleanup) aborts the run without writing (exit 5).
Exit 0 written or present, 3 not ready, 4 no input for H, 5 inputs changed (retried), 1 error.
"""
from __future__ import annotations

import bisect
from array import array
import calendar
import gzip
import hashlib
import json
import os
import re
import sys
import time
from pathlib import Path
from typing import Optional

SYMBOL = "BTCUSDT"
FILE_RE = re.compile(r"^(?P<stream>[a-z]+)_(?P<session>.+)_(?P<hour>\d{10})_(?P<part>\d{3})\.(?P<rest>.+)$")
RANGES_CAP = 200


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as fh:
        for b in iter(lambda: fh.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def hour_add(hour: str, k: int) -> str:
    return time.strftime("%Y%m%d%H", time.gmtime(calendar.timegm(time.strptime(hour, "%Y%m%d%H")) + 3600 * k))


def inventory(sd: Path, hour: str) -> tuple:
    """(complete chunks [(manifest dict, gz path, manifest path)], problems, open parts) of S's spot stream in hour."""
    names = sorted(os.listdir(sd))
    chunks, problems, parts = [], [], []
    for n in names:
        m = FILE_RE.match(n)
        if not m or m.group("hour") != hour or m.group("stream") != "spot":
            continue
        rest = m.group("rest")
        if ".failed." in n or ".recovered." in n:
            problems.append(f"failure or recovery artefact {n}")
        elif rest == "jsonl.part":
            parts.append(n)
        elif rest == "jsonl.gz" and n[:-len("jsonl.gz")] + "manifest.json" not in names:
            problems.append(f"chunk without manifest {n}")
        elif rest == "manifest.json":
            try:
                man = json.load(open(sd / n, encoding="utf-8"))
            except FileNotFoundError:
                raise                                          # deleted meanwhile: the run writes nothing
            except (OSError, ValueError):
                problems.append(f"unreadable manifest {n}")
                continue
            if man.get("status") != "complete" or not (sd / str(man.get("gz"))).is_file():
                problems.append(f"manifest not complete or its gz missing {n}")
                continue
            chunks.append((man, sd / man["gz"], sd / n))
    return chunks, problems, parts


def verify(gz: Path, man: dict) -> bool:
    """The chunk equals its manifest: gz sha256, raw sha256, newline count, no bytes after the last newline."""
    if sha256_file(gz) != man.get("gz_sha256"):
        return False
    hr, n, tail = hashlib.sha256(), 0, b""
    with gzip.open(gz, "rb") as fh:
        for b in iter(lambda: fh.read(1 << 20), b""):
            hr.update(b)
            n += b.count(b"\n")
            tail = b[-1:]
    return hr.hexdigest() == man.get("raw_sha256") and n == man.get("raw_lines") and tail in (b"", b"\n")


NONE = -(1 << 63)                                               # "no wall time" in the wall-time array


class Trades:
    """Every BTCUSDT trade event S received in the read range, in compact typed arrays (QMS #154: about 40 bytes per
    trade; tuples and a per-id dict exceeded the 300 MB stage cap on busy hours): per occurrence its m, trade id, trade
    time T, wall time (us) and a 64-bit hash of its payload, in m order after finish(); per unique id (sorted) its
    smallest and largest m; the conflicting ids (an id received with two different payloads); and the m of every
    malformed BIN_TRADE message."""

    def __init__(self) -> None:
        self.m, self.id, self.T, self.wall = array("q"), array("q"), array("q"), array("q")
        self.h = array("Q")
        self.conflicts: set = set()
        self.malformed_m: list = []

    def add(self, line: bytes) -> None:
        """Every line is parsed and classified structurally (#153 R3): an unparseable line could be a trade, so it is
        malformed evidence that cannot be placed in time; a BIN_TRADE msg must carry an exact integer m."""
        try:
            e = json.loads(line)
        except ValueError:
            self.malformed_m.append(None)
            return
        if not isinstance(e, dict):
            self.malformed_m.append(None)
            return
        if e.get("f") != "BIN_TRADE" or e.get("k") != "msg":
            return
        m = e.get("m")
        if type(m) is not int:                                  # no lossy coercion (a float, string or bool m)
            self.malformed_m.append(None)
            return
        try:
            p = json.loads(e["p"])
            ok = (isinstance(p, dict) and p.get("e") == "trade" and p.get("s") == SYMBOL
                  and all(isinstance(p.get(k), int) and not isinstance(p.get(k), bool) for k in ("t", "T")))
        except (ValueError, KeyError, TypeError):
            ok = False
        if not ok:
            self.malformed_m.append(m)
            return
        wall = e.get("t")
        self.m.append(m)
        self.id.append(p["t"])
        self.T.append(p["T"])
        self.wall.append(int(round(wall * 1e6)) if type(wall) in (int, float) else NONE)
        self.h.append(int.from_bytes(hashlib.blake2b(e["p"].encode(), digest_size=8).digest(), "big"))

    def finish(self) -> None:
        n = len(self.m)
        order = sorted(range(n), key=self.m.__getitem__)          # stable: equal m keep the read order
        self.m, self.id, self.T, self.wall, self.h = (array(a.typecode, (a[k] for k in order))
                                                      for a in (self.m, self.id, self.T, self.wall, self.h))
        del order
        self.uid, self.min_m, self.max_m = array("q"), array("q"), array("q")
        first_h = None
        for k in sorted(range(n), key=self.id.__getitem__):      # stable: per id in m order
            i, mm, hh = self.id[k], self.m[k], self.h[k]
            if self.uid and self.uid[-1] == i:
                self.max_m[-1] = max(self.max_m[-1], mm)
                if hh != first_h:
                    self.conflicts.add(i)
            else:
                self.uid.append(i)
                self.min_m.append(mm)
                self.max_m.append(mm)
                first_h = hh

    def span(self, i: int) -> Optional[tuple]:
        """(smallest m, largest m) of trade id i, or None when it was not received."""
        k = bisect.bisect_left(self.uid, i)
        return (self.min_m[k], self.max_m[k]) if k < len(self.uid) and self.uid[k] == i else None


def pct(v: list, q: float) -> Optional[float]:
    return round(v[min(len(v) - 1, int(q * len(v)))], 1) if v else None


def runs(ids: list, lo: int, hi: int) -> list:
    """Missing id ranges [a, b] between lo and hi given the sorted unique ids."""
    out, prev = [], lo - 1
    for i in ids:
        if i > prev + 1:
            out.append([prev + 1, i - 1])
        prev = i
    if hi > prev:
        out.append([prev + 1, hi])
    return out


def evaluate(tr: Trades, m0: int, m1: int) -> dict:
    a, b = bisect.bisect_left(tr.m, m0), bisect.bisect_left(tr.m, m1)
    n = b - a
    bad = [x for x in tr.malformed_m if x is None or m0 <= x < m1]
    ids = sorted(set(tr.id[a:b]))
    edges = {ids[0] - 1, ids[-1] + 1} if ids else set()
    r = {"m0": m0, "m1": m1, "count": n, "unique": len(ids), "dups_in_window": n - len(ids),
         "first": ids[0] if ids else None, "last": ids[-1] if ids else None, "missing_ranges": [], "missing_ids": 0,
         "predecessor": None, "successor": None,
         "conflicting_ids": sorted((set(ids) | edges) & tr.conflicts)[:RANGES_CAP],   # #153 R1: with the witnesses
         "malformed_in_window": len(bad),
         "delay_ms": None}
    if n:
        d = sorted(tr.wall[k] / 1000.0 - tr.T[k] for k in range(a, b) if tr.wall[k] != NONE)
        r["delay_ms"] = {"p50": pct(d, 0.5), "p99": pct(d, 0.99), "max": round(d[-1], 1)} if d else None
        miss = runs(ids, ids[0], ids[-1])
        r["missing_ranges"], r["missing_ids"] = miss[:RANGES_CAP], sum(y - x + 1 for x, y in miss)
        p, q_ = tr.span(ids[0] - 1), tr.span(ids[-1] + 1)
        if p is not None and p[0] < m0:
            r["predecessor"] = {"id": ids[0] - 1, "m": p[0]}
        if q_ is not None and q_[1] >= m1:
            r["successor"] = {"id": ids[-1] + 1, "m": q_[1]}
    if bad:
        r["status"], r["reason"] = "invalid", "malformed BIN_TRADE message received in W"
    elif not n:
        r["status"], r["reason"] = "not_eligible", "empty"
    elif r["conflicting_ids"]:
        r["status"], r["reason"] = "not_eligible", "conflict"
    elif r["missing_ids"]:
        r["status"], r["reason"] = "not_eligible", "gap"
    elif r["predecessor"] is None:
        r["status"], r["reason"] = "not_eligible", "no_predecessor"
    elif r["successor"] is None:
        r["status"], r["reason"] = "not_eligible", "no_successor"
    else:
        r["status"], r["reason"] = "contiguous", None
    return r


def run(raw_ns_dir: str, seg_result: str, out_dir: str) -> tuple:
    sp = Path(seg_result)
    seg = json.loads(sp.read_text(encoding="utf-8"))
    sid, hour = str(seg.get("session") or ""), str(seg.get("hour") or "")
    if not re.match(r"^\d+_[0-9a-f]+$", sid) or not re.match(r"^\d{10}$", hour):
        raise ValueError("the segments result names no valid session and hour")
    out = Path(out_dir)
    dest = out / f"bin_windows_{sid}_{hour}.json"
    if dest.exists():
        return "exists", None
    sd = Path(raw_ns_dir) / f"session_{sid}"
    hp, hn = hour_add(hour, -1), hour_add(hour, 1)
    try:
        return collect(sd, sid, hour, hp, hn, sp, seg, out, dest)
    except FileNotFoundError:
        return "inputs_changed", None              # a file vanished (e.g. the raw sync's cleanup): nothing written


def collect(sd: Path, sid: str, hour: str, hp: str, hn: str, sp: Path, seg: dict, out: Path, dest: Path) -> tuple:
    inv = {h: inventory(sd, h) for h in (hp, hour, hn)}
    if inv[hour][2] or inv[hn][2]:
        return "not_ready", None                                   # an open part of H or H+1
    problems = [p for h in inv for p in inv[h][1]]
    if not inv[hour][0] and not inv[hour][1]:
        return "no_input", None                                    # C3: absent evidence is unknown, not invalid
    if not inv[hour][0]:
        problems.append(f"no complete spot chunk of {hour}")
    h0 = calendar.timegm(time.strptime(hour, "%Y%m%d%H"))
    later = sorted(n for n in os.listdir(sd) if (FILE_RE.match(n) or {}) and FILE_RE.match(n).group("stream") == "spot"
                   and FILE_RE.match(n).group("hour") > hn)
    # absent neighbours that S should have (not explained by its start or end in H): those witnesses are unknown
    prev_unexplained = not inv[hp][0] and not inv[hp][1] and int(sid.split("_")[0]) < h0
    next_unexplained = not inv[hn][0] and not inv[hn][1] and bool(later)
    tr, chunks = Trades(), []
    for h in sorted(inv):
        for man, gz, mp in sorted(inv[h][0], key=lambda c: c[0].get("first_ordinal") or 0):
            rec = {"file": gz.name, "gz_sha256": man.get("gz_sha256"), "manifest_sha256": sha256_file(mp)}
            try:
                ok = verify(gz, man)
            except FileNotFoundError:
                raise
            except (OSError, EOFError, ValueError) as e:
                ok = False
                problems.append(f"unreadable chunk {gz.name}: {type(e).__name__}")
            chunks.append({**rec, "verified": ok})
            if not ok:
                problems.append(f"chunk does not match its manifest {gz.name}")
                continue
            with gzip.open(gz, "rb") as fh:
                for line in fh:
                    tr.add(line)
    tr.finish()
    wins = []
    for w in seg.get("windows") or []:
        mp_ = w.get("mapped") if isinstance(w, dict) else None
        base = {"window_ts": (w or {}).get("window_ts"), "segments_status": (w or {}).get("status")}
        if problems:
            wins.append({**base, "status": "invalid", "reason": "an input chunk is missing, unverified or damaged"})
        elif not (isinstance(mp_, dict) and all(isinstance(mp_.get(k), int) for k in ("m0", "m1"))
                  and mp_["m1"] > mp_["m0"]):
            wins.append({**base, "status": "unknown", "reason": "not mapped to the monotonic clock"})
        else:
            r = evaluate(tr, mp_["m0"], mp_["m1"])
            if (r["reason"] == "no_predecessor" and prev_unexplained) or \
                    (r["reason"] == "no_successor" and next_unexplained):
                r["status"], r["reason"] = "unknown", f"{r['reason']}: the neighbouring hour's chunks are absent"
            wins.append({**base, **r})
    res = {"tool": "bin_windows.py", "tool_sha256": sha256_file(Path(__file__)), "symbol": SYMBOL,
           "binding": {"session": sid, "hour": hour, "segments_result": {"file": sp.name, "sha256": sha256_file(sp)},
                       "chunks": chunks},
           "problems": problems[:50], "trades_read": len(tr.m), "conflicting_ids_in_read_range": len(tr.conflicts),
           "made_at": time.time(), "windows": wins,
           "note": "receive-time trade-id evidence; not trade-time completeness and no delay bound"}
    out.mkdir(parents=True, exist_ok=True)
    tmp = out / f".{dest.name}.tmp{os.getpid()}"
    tmp.write_text(json.dumps(res, indent=1))
    with open(tmp, "r+b") as fh:
        os.fsync(fh.fileno())
    os.link(tmp, dest)
    tmp.unlink()
    return "written", res


def main(argv: list) -> int:
    if len(argv) != 3:
        print(__doc__.strip().splitlines()[-2])
        return 1
    try:
        st, _ = run(*argv)
    except Exception as e:  # noqa: BLE001
        print(f"bin_windows failed: {e!r}"[:400])
        return 1
    print(f"bin_windows {argv[1]}: {st}")
    return {"not_ready": 3, "no_input": 4, "inputs_changed": 5}.get(st, 0)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
