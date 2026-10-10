"""pair_compare.py -- recorder v4 revision 6 PILOT report (QMS #103r1 R1; corrected at QMS #104 P5 and #104r2 F2):
what does the second, raw-only PM connection (stream `pmb`) deliver that the primary (`pm`) does not?

Nothing is merged or deduplicated in the data; this is a read-only measurement.

Identity.  Every decoded event dictionary of every received message is serialised canonically (sorted keys) and
hashed.  Identical published events arrive byte-equivalent on both connections, so per market the two multisets are
compared key by key with multiplicities preserved: matched = min(primary, backup); the excess on one side is that
side's "only" occurrences.  A key seen more than once on EITHER side is AMBIGUOUS: its excess is reported as
ambiguous excess and never counted as an additional event, and it is excluded from the arrival-time statistics.

Categories (QMS #104 P5).  Unambiguous excess is split by event type: `price_change` dictionaries (and their entries),
`last_trade_price` notifications, `best_bid_ask`, `new_market`, `book` (subscription snapshots -- in the first
`snapshot_window_s` of an epoch -- vs other books) and other types.  ONLY unambiguous price_change dictionaries and
last_trade_price notifications form the claimed additional changes/trades; every other category stays visible.

Recorded primary gaps (QMS #104 P5, #104r2 F2).  For every epoch transition of the primary, a recorded gap runs from
the EARLIEST explicit disconnect evidence of the old epoch -- a forced-drop marker naming the feed and epoch, `close`
or `reconnect_plan`; a diagnostic `error` record is NOT disconnect evidence -- to the first payload of the next epoch;
the first book of the next epoch is reported separately.  A transition without such a marker uses the old epoch's
last payload and is flagged `start_estimated`; a missing next payload leaves the end unknown (the overlap end is used
and flagged).  Intervals are unioned on the monotonic clock `m`.  Only time inside the period both connections were
delivering data counts; time outside it is a start/stop edge.  "Outside a recorded primary gap" means only that no
disconnect was recorded at that moment: it does NOT establish that the primary was connected or complete.

Market captures vs nominal windows (QMS #104r2 F2).  `totals` and each market's `claimed_additional_changes_trades`
cover the whole overlapping capture of that market, prefetch and linger included.  `nominal_window_totals` counts,
for markets whose nominal window [window_ts, end_ts) both connections covered, only events whose receive wall time
lies inside that window, and only recorded-gap time inside it; the same markets' events before window_ts (prefetch)
and at or after end_ts (linger) are reported separately.  Clock mapping: the recorder stamps every envelope with its
receive wall time `t` and monotonic time `m` together, so an event's window membership uses its own `t`, and a gap
endpoint (always a recorded envelope: marker, payload, or the overlap end) uses that envelope's own `t`.

usage: python pair_compare.py <raw session dir> [--snapshot-window-s 2.0]
"""
from __future__ import annotations

import hashlib
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import raw_replay as rr  # noqa: E402

CONTROL = ("PING", "PONG", "{}", "")
BENEFIT_TYPES = ("price_change", "last_trade_price")
LOCATIONS = ("in_recorded_primary_gap", "outside_recorded_primary_gap", "at_start_stop_edge")


def _pct(xs: list, q: float):
    if not xs:
        return None
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(q * len(xs)))]


def _summ(xs: list) -> dict:
    return {"n": len(xs), "p50": _pct(xs, 0.5), "p95": _pct(xs, 0.95), "p99": _pct(xs, 0.99),
            "max": max(xs) if xs else None, "min": min(xs) if xs else None}


def _events(e: dict):
    """(event_index, canonical key digest, event_type, n_entries) for each event dictionary of a received message."""
    p = e["p"]
    if e.get("pt") == "b64" or p in CONTROL:
        return []
    try:
        d = json.loads(p)
    except ValueError:
        return [(0, hashlib.sha1(("unparseable:" + p).encode()).digest(), "unparseable", 0)]
    out = []
    for i, x in enumerate(d if isinstance(d, list) else [d]):
        if not isinstance(x, dict):
            continue
        k = json.dumps(x, sort_keys=True, separators=(",", ":"))
        et = str(x.get("event_type") or x.get("type") or "?")
        out.append((i, hashlib.sha1(k.encode()).digest(), et, len(x.get("price_changes") or []) if et == "price_change" else 0))
    return out


def _is_data(e: dict) -> bool:
    return e["k"] == "msg" and e["p"] not in CONTROL


def _gaps(envs: list, drop_marks: dict, feed: str, lo: tuple, hi: tuple) -> dict:
    """Recorded primary gap intervals of one connection, unioned, and per-transition details.  lo/hi are the overlap
    bounds as (m, t) of the envelopes defining them; every endpoint carries its own envelope's (m, t)."""
    first_data, last_data, first_book, markers = {}, {}, {}, defaultdict(list)
    for e in envs:
        ep = e["e"]
        if _is_data(e):
            first_data.setdefault(ep, (e["m"], e["t"]))
            last_data[ep] = (e["m"], e["t"])
            if ep not in first_book and '"book"' in e["p"]:
                first_book[ep] = e["m"]
        elif e["k"] in ("close", "reconnect_plan"):          # QMS #104r2 E5: an "error" is no disconnect
            markers[ep].append((e["m"], e["t"]))
    for (f, ep), ms in drop_marks.items():
        if f == feed:
            markers[ep].extend(ms)
    eps = sorted(first_data)
    trans, raw = [], []
    for a, b in zip(eps, eps[1:]):
        start = min(markers[a]) if markers.get(a) else None
        est = start is None
        if est:
            start = last_data[a]
        end = first_data[b]
        trans.append({"from_epoch": a, "to_epoch": b, "start_m": start[0], "end_m": end[0], "start_t": start[1],
                      "end_t": end[1], "start_estimated": est, "seconds": round((end[0] - start[0]) / 1e9, 4),
                      "first_book_s": None if b not in first_book else round((first_book[b] - start[0]) / 1e9, 4)})
        raw.append((start, end))
    if eps and markers.get(eps[-1]):                                  # a disconnect with no later epoch
        start = min(markers[eps[-1]])
        if start[0] > last_data[eps[-1]][0] - 1:
            trans.append({"from_epoch": eps[-1], "to_epoch": None, "start_m": start[0], "end_m": None,
                          "start_t": start[1], "end_t": None, "start_estimated": False, "seconds": None,
                          "end_unknown": True})
            raw.append((start, hi))
    merged = []
    for a, b in sorted(raw):
        if merged and a[0] <= merged[-1][1][0]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], b))
        else:
            merged.append((a, b))
    inside = [(max(a, lo), min(b, hi)) for a, b in merged if min(b, hi)[0] > max(a, lo)[0]]
    return {"transitions": trans, "intervals_inside_overlap": [(a[0], b[0]) for a, b in inside],
            "wall_intervals_inside_overlap": [(a[1], b[1]) for a, b in inside]}


def _window(slug: str):
    try:
        ts = int(slug.rsplit("-", 1)[1])
        span = int(slug.split("-")[2].rstrip("m")) * 60
        return ts, ts + span
    except (IndexError, ValueError):
        return None, None


def compare(session_dir: str | Path, snapshot_window_s: float = 2.0) -> dict:
    sd = Path(session_dir)
    by_feed = {"pm": defaultdict(list), "pmb": defaultdict(list)}
    for st in ("pm", "pmb"):
        for e in rr.iter_envelopes(sd, st):
            by_feed[st][e["f"].split(":", 1)[1]].append(e)
    drop_marks = defaultdict(list)                                    # (feed, epoch) -> [(m, t)] forced-drop markers
    for e in rr.iter_envelopes(sd, "ctrl"):
        if e["k"] != "status":
            continue
        try:
            c = json.loads(e["p"])
        except ValueError:
            continue
        if isinstance(c, dict) and c.get("event") == "drop_plan_fire" and c.get("epochs_before"):
            for f, ep in c["epochs_before"].items():
                drop_marks[(f, ep)].append((e["m"], e["t"]))
    markets = sorted(set(by_feed["pm"]) & set(by_feed["pmb"]))
    report = {"markets": {}, "only_primary_markets": sorted(set(by_feed["pm"]) - set(by_feed["pmb"])),
              "only_backup_markets": sorted(set(by_feed["pmb"]) - set(by_feed["pm"]))}
    tot, tot_window, tot_pl = Counter(), Counter(), Counter()
    all_dpf = []
    for slug in markets:
        P, Bk = by_feed["pm"][slug], by_feed["pmb"][slug]
        occ = {"pm": defaultdict(list), "pmb": defaultdict(list)}
        types, entries = {}, {}
        for st, envs in (("pm", P), ("pmb", Bk)):
            for e in envs:
                if e["k"] != "msg":
                    continue
                for i, key, et, n in _events(e):
                    occ[st][key].append((e["m"], e.get("pf"), e["e"], e["o"], i, e["t"]))
                    types[key], entries[key] = et, n
        pd = [(e["m"], e["t"]) for e in P if _is_data(e)]
        bd = [(e["m"], e["t"]) for e in Bk if _is_data(e)]
        lo, hi = (max(min(pd), min(bd)), min(max(pd), max(bd))) if pd and bd else ((0, 0.0), (0, 0.0))
        g = _gaps(P, drop_marks, "PM:" + slug, lo, hi)
        gap_ns = sum(b - a for a, b in g["intervals_inside_overlap"])
        w0, w1 = _window(slug)
        complete = bool(pd and bd and w0 is not None
                        and min(t for _, t in pd) <= w0 and max(t for _, t in pd) >= w1
                        and min(t for _, t in bd) <= w0 and max(t for _, t in bd) >= w1)
        bk_first = {}
        for e in Bk:
            if _is_data(e):
                bk_first.setdefault(e["e"], e["m"])
        c, cw, cpl = Counter(), Counter(), Counter()
        dpf, examples = [], []
        for key in sorted(set(occ["pm"]) | set(occ["pmb"])):         # deterministic order
            a, b = occ["pm"].get(key, []), occ["pmb"].get(key, [])
            et = types[key]
            ambiguous = len(a) > 1 or len(b) > 1
            c["matched"] += min(len(a), len(b))
            if not ambiguous:
                for x, y in zip(a, b):
                    if x[1] is not None and y[1] is not None:
                        dpf.append((y[1] - x[1]) / 1e6)
            for x in a[len(b):]:
                c[("ambiguous_excess_primary_" if ambiguous else "primary_only_") + et] += 1
            for y in b[len(a):]:
                if ambiguous:
                    c["ambiguous_excess_backup_" + et] += 1
                    continue
                inside = lo[0] <= y[0] <= hi[0]
                in_gap = any(g0 <= y[0] <= g1 for g0, g1 in g["intervals_inside_overlap"])
                where = LOCATIONS[0] if in_gap else (LOCATIONS[1] if inside else LOCATIONS[2])
                if et == "book":
                    snap = y[0] - bk_first.get(y[2], -10 ** 30) <= snapshot_window_s * 1e9
                    c[f"backup_only_book_{'subscription_snapshot' if snap else 'other'}_{where}"] += 1
                elif et in BENEFIT_TYPES:
                    c[f"backup_only_{et}_{where}"] += 1
                    if et == "price_change":
                        c[f"backup_only_price_change_entries_{where}"] += entries[key]
                    if complete:                                      # F2: nominal-window membership by own wall t
                        if w0 <= y[5] < w1:
                            cw[f"claimed_{where}"] += 1
                        else:
                            cpl[f"claimed_{'prefetch' if y[5] < w0 else 'linger'}_{where}"] += 1
                    if len(examples) < 10:
                        examples.append({"type": et, "m": y[0], "t": y[5], "epoch": y[2], "o": y[3],
                                         "event_index": y[4], "where": where})
                else:
                    c[f"backup_only_other_{et}_{where}"] += 1
        benefit = {w: c[f"backup_only_price_change_{w}"] + c[f"backup_only_last_trade_price_{w}"] for w in LOCATIONS}
        market = {
            "nominal_window": [w0, w1], "nominal_window_covered_by_both": complete,
            "overlap_seconds": round((hi[0] - lo[0]) / 1e9, 1),
            "recorded_primary_gaps": g["transitions"],
            "recorded_primary_gap_seconds_inside_overlap": round(gap_ns / 1e9, 4),
            "events": dict(sorted(c.items())), "claimed_additional_changes_trades": benefit,
            "claimed_per_recorded_primary_gap_second": round(benefit[LOCATIONS[0]] / (gap_ns / 1e9), 3) if gap_ns else None,
            "arrival_backup_minus_primary_ms_perf_unambiguous": _summ(dpf),
            "backup_first_fraction": round(sum(1 for x in dpf if x < 0) / len(dpf), 4) if dpf else None,
            "examples": examples}
        if complete:
            gap_in_window = sum(max(0.0, min(b, w1) - max(a, w0)) for a, b in g["wall_intervals_inside_overlap"])
            market["in_nominal_window"] = {**{f"claimed_{w}": cw[f"claimed_{w}"] for w in LOCATIONS},
                                           "recorded_primary_gap_seconds": round(gap_in_window, 4)}
            market["prefetch_and_linger"] = dict(sorted(cpl.items()))
            tot_window.update({f"claimed_{w}": cw[f"claimed_{w}"] for w in LOCATIONS})     # zeros stay visible
            tot_window["recorded_primary_gap_ms"] += int(gap_in_window * 1000)
            tot_window["windows"] += 1
            tot_pl.update(cpl)
        report["markets"][slug] = market
        tot.update(c)
        tot.update({f"claimed_{w}": v for w, v in benefit.items()})
        tot["recorded_primary_gap_ms_inside_overlap"] += int(gap_ns / 1e6)
        all_dpf += dpf
    storage = defaultdict(lambda: {"raw_bytes": 0, "gz_bytes": 0, "lines": 0})
    for m in sd.glob("*.manifest.json"):
        man = json.loads(m.read_text(encoding="utf-8"))
        st = man.get("stream")
        if st in ("pm", "pmb"):
            storage[st]["raw_bytes"] += man.get("raw_bytes") or 0
            storage[st]["gz_bytes"] += man.get("gz_bytes") or 0
            storage[st]["lines"] += man.get("raw_lines") or 0
    report["totals"] = dict(sorted(tot.items()))
    report["nominal_window_totals"] = dict(sorted(tot_window.items()))
    report["covered_markets_prefetch_and_linger"] = dict(sorted(tot_pl.items()))
    report["arrival_backup_minus_primary_ms_perf_unambiguous"] = _summ(all_dpf)
    report["storage"] = dict(storage)
    report["meaning"] = ("Claimed additional events are unambiguous price_change dictionaries and last_trade_price "
                         "notifications the primary did not deliver.  'in_recorded_primary_gap': they arrived inside "
                         "a recorded primary disconnect (explicit close, reconnect plan or forced drop, to the next "
                         "payload); 'outside_recorded_primary_gap': no primary disconnect was recorded then -- this "
                         "does not establish that the primary was connected or complete; edges are start/stop order.  "
                         "'totals' cover whole market captures including prefetch and linger; "
                         "'nominal_window_totals' cover only events received inside [window_ts, end_ts) of windows "
                         "both connections covered, with their prefetch/linger events reported separately.  Ambiguous "
                         "excess, snapshots, BBO and announcements are reported, never claimed.  No cause (server- or "
                         "client-side) is established by this comparison, and a day without natural gaps does not "
                         "prove no future benefit.")
    return report


def main(argv: list[str]) -> int:
    w = float(argv[argv.index("--snapshot-window-s") + 1]) if "--snapshot-window-s" in argv else 2.0
    print(json.dumps(compare(argv[0], w), indent=1, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
