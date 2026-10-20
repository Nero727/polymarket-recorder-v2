"""delta_measure.py -- the main-to-backup receive delay of byte-identical last_trade_price notifications, to fix the
matching parameter DELTA of the union trades tape (DESIGN_RESEARCH_READY.md H1, H5 step 1; approved design #150r2).
A one-off, read-only measurement; its report goes to review with the union producer.

For each UTC hour given: the main session's pm chunks and the backup session(s)' pmb chunks of that hour (complete
chunks only, each verified against its manifest first).  Every last_trade_price event of a msg envelope (a payload
that is one event object or a list of them) is an occurrence (source, m); its identity is its canonical JSON (sorted
keys).  Per identity, main and backup occurrences in m order are paired by the canonical two-pointer greedy of H1 with
a PROVISIONAL bound PROBE_S (10 s, far above the expected delay); d = m_backup - m_main.
Report per hour and overall: occurrences per source, pairs, main-only and backup-only counts, identities with more
than one occurrence in a source, |d| quantiles (p50, p90, p99, p99.9, max), signed d quantiles, the share of pairs
with |d| within 0.25 / 0.5 / 1 / 2 / 5 s, and the largest |d| pairs.  Which source received first is reported too.
DELTA (for the reviewed producer) = p99.9 of |d| over the measured hours plus a margin, chosen in review; a large
backup-only or main-only share is reported, never hidden.
Usage: delta_measure.py RAW_ROOT MAIN_SESSION_DIRNAME BACKUP_SESSION_DIRNAME[,...] HOUR[,HOUR...] OUT_JSON [PROBE_S]
"""
from __future__ import annotations

import gzip
import hashlib
import json
import os
import re
import sys
import time
from pathlib import Path

PROBE_S = 10.0
FILE_RE = re.compile(r"^(?P<stream>[a-z]+)_(?P<session>.+)_(?P<hour>\d{10})_(?P<part>\d{3})\.(?P<rest>.+)$")


def chunks(sd: Path, stream: str, hour: str) -> tuple:
    """(complete (manifest, gz) of stream in hour, problems)."""
    out, problems = [], []
    names = sorted(os.listdir(sd))
    for n in names:
        m = FILE_RE.match(n)
        if not m or m.group("stream") != stream or m.group("hour") != hour:
            continue
        if m.group("rest") == "jsonl.part" or ".failed." in n or ".recovered." in n:
            problems.append(f"not final {n}")
        elif m.group("rest") == "manifest.json":
            man = json.load(open(sd / n, encoding="utf-8"))
            gz = sd / str(man.get("gz"))
            if man.get("status") != "complete" or not gz.is_file():
                problems.append(f"no complete gz for {n}")
            else:
                out.append((man, gz))
    return out, problems


def verified_lines(man: dict, gz: Path):
    """Yields the chunk's lines after checking gz sha256, raw sha256 and the line count (raises ValueError)."""
    h = hashlib.sha256()
    with open(gz, "rb") as fh:
        for b in iter(lambda: fh.read(1 << 20), b""):
            h.update(b)
    if h.hexdigest() != man.get("gz_sha256"):
        raise ValueError(f"{gz.name}: gz sha256 differs from its manifest")
    hr, n = hashlib.sha256(), 0
    with gzip.open(gz, "rb") as fh:
        for b in iter(lambda: fh.read(1 << 20), b""):
            hr.update(b)
            n += b.count(b"\n")
    if hr.hexdigest() != man.get("raw_sha256") or n != man.get("raw_lines"):
        raise ValueError(f"{gz.name}: raw content differs from its manifest")
    with gzip.open(gz, "rb") as fh:
        yield from fh


def events(line: bytes):
    """(m, identity) of every last_trade_price event of a msg envelope."""
    if b"last_trade_price" not in line:
        return
    e = json.loads(line)
    if e.get("k") != "msg" or type(e.get("m")) is not int:
        return
    p = json.loads(e["p"])
    for x in (p if isinstance(p, list) else [p]):
        if isinstance(x, dict) and x.get("event_type") == "last_trade_price":
            yield e["m"], json.dumps(x, sort_keys=True, separators=(",", ":"))


def greedy(a: list, b: list, delta_ns: int) -> tuple:
    """The canonical two-pointer greedy of H1 over sorted m lists: (pairs [(ma, mb)], unpaired a, unpaired b)."""
    i = j = 0
    pairs, ua, ub = [], 0, 0
    while i < len(a) and j < len(b):
        if abs(a[i] - b[j]) <= delta_ns:
            pairs.append((a[i], b[j]))
            i += 1
            j += 1
        elif a[i] < b[j]:
            ua += 1
            i += 1
        else:
            ub += 1
            j += 1
    return pairs, ua + len(a) - i, ub + len(b) - j


def q(v: list, x: float):
    return v[min(len(v) - 1, int(x * len(v)))] if v else None


def summary(occ_main: dict, occ_back: dict) -> dict:
    ds, ua, ub, top = [], 0, 0, []
    for ident in set(occ_main) | set(occ_back):
        a, b = sorted(occ_main.get(ident, [])), sorted(occ_back.get(ident, []))
        pairs, x, y = greedy(a, b, int(PROBE_S * 1e9))         # PROBE_S read at call time (module global)
        ua, ub = ua + x, ub + y
        for ma, mb in pairs:
            ds.append((mb - ma) / 1e9)
    ab = sorted(abs(d) for d in ds)
    sd = sorted(ds)
    return {
        "occurrences": {"main": sum(map(len, occ_main.values())), "backup": sum(map(len, occ_back.values()))},
        "identities": {"main": len(occ_main), "backup": len(occ_back),
                       "repeated_main": sum(len(v) > 1 for v in occ_main.values()),
                       "repeated_backup": sum(len(v) > 1 for v in occ_back.values())},
        "pairs": len(ds), "main_only": ua, "backup_only": ub,
        "abs_d_s": {k: (round(q(ab, f), 4) if ab else None) for k, f in
                    (("p50", .5), ("p90", .9), ("p99", .99), ("p99.9", .999))} | {"max": round(ab[-1], 4) if ab else None},
        "signed_d_s": {k: (round(q(sd, f), 4) if sd else None) for k, f in (("p1", .01), ("p50", .5), ("p99", .99))},
        "backup_first_share": round(sum(d < 0 for d in ds) / len(ds), 4) if ds else None,
        "share_within_s": {str(t): round(sum(x <= t for x in ab) / len(ab), 6) if ab else None
                           for t in (0.25, 0.5, 1, 2, 5)},
        "largest_abs_d_s": [round(x, 4) for x in ab[-10:]]}


def run(raw_root: str, main_sd: str, back_sds: str, hours: str, out_json: str) -> dict:
    root = Path(raw_root)
    res = {"tool": "delta_measure.py", "tool_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
           "probe_s": PROBE_S, "main": main_sd, "backup": back_sds.split(","),
           "made_at": time.time(), "hours": {}}
    all_m, all_b = {}, {}
    for hour in hours.split(","):
        occ_m, occ_b, problems, nchunks = {}, {}, [], {}
        for ns, sdn, stream, occ in [("dev", main_sd, "pm", occ_m)] + \
                [("second", b, "pmb", occ_b) for b in back_sds.split(",")]:
            sd = root / ns / sdn
            if not sd.is_dir():
                problems.append(f"no session directory {ns}/{sdn}")
                continue
            cs, pr = chunks(sd, stream, hour)
            problems += pr
            nchunks[f"{ns}/{sdn}"] = len(cs)                        # full chunks only (compacted ones are not read)
            for man, gz in sorted(cs, key=lambda c: c[0].get("first_ordinal") or 0):
                for line in verified_lines(man, gz):
                    for m, ident in events(line):
                        occ.setdefault(ident, []).append(m)
        if not nchunks.get(f"dev/{main_sd}"):
            problems.append(f"no complete main pm chunk of {hour}")
        if not any(v for k, v in nchunks.items() if k.startswith("second/")):
            problems.append(f"no complete backup pmb chunk of {hour} (compacted by stage 3, or no session)")
        res["hours"][hour] = {"problems": problems, "chunks": nchunks, **summary(occ_m, occ_b)}
        for src, dst in ((occ_m, all_m), (occ_b, all_b)):
            for k, v in src.items():
                dst.setdefault(k, []).extend(v)
    res["overall"] = summary(all_m, all_b)
    Path(out_json).write_text(json.dumps(res, indent=1))
    return res


if __name__ == "__main__":
    if len(sys.argv) not in (6, 7):
        print(__doc__.strip().splitlines()[-1])
        sys.exit(1)
    if len(sys.argv) == 7:
        PROBE_S = float(sys.argv[6])                                  # a wider provisional bound (#156 note)
    r = run(*sys.argv[1:6])
    print(json.dumps(r["overall"], indent=1))
