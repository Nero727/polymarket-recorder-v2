"""m5_windows.py -- read-only usability check of the BTC Up/Down 5-minute windows in raw namespace "m5" (2026-11-16;
revised after QMS #194 R1).

Operator rule: a window W (feed PM:btc-updown-5m-<W>, span 300 s) is usable only if its book is captured from at most
5 s after the start to at most 5 s before the end, with every gap marked.  Applied here as: the book of BOTH subscribed
tokens is valid at W+5 and at W+295, and every hole in that validity which intersects R = [W+5, W+295] is marked.

  epoch          one (session, epoch) of the feed.  It counts only with its `open` record and a `sent` subscription
                 record naming exactly two distinct asset ids: the expected tokens are those, never inferred from the
                 books that arrived.  Other epochs are reported as rejected and give no coverage.
  valid          a token's book is valid from a `book` message for it inside the epoch until the epoch ends or an
                 invalidation; both tokens valid = covered.
  invalidations  (marked) a recorded pm loss interval of the session (ctrl `overflow_invalid_interval` or
                 `write_failure_invalid_interval`, as raw_replay.py applies them): every book of the session is invalid
                 from the interval's first_t, and a book is valid again only at a snapshot strictly after the
                 interval's last lost record (its last_o when recorded, else its last_t);
                 (marked) an undecodable or unparseable message: every book of its epoch is invalid until the next
                 snapshot.
  epoch end      (marked) its `close` record; (UNMARKED) without one (its session ended), its last record.
  holes          only holes intersecting R count.  A hole is marked when the covered interval before it ended at a
                 marked end; a hole containing W+5 or W+295, or one after an unmarked end, makes the window not usable.
An epoch without a close record whose last record is after W+295 leaves no hole in R: its unmarked end lies outside
the rule.  Ordinal continuity is not checked here (the chunk manifests and the day seal account for ordinals).
Other record kinds of the feed (anything but msg, open, close, sent, ping, ctrl_pong, pong) are listed as markers.

Reads the pm and ctrl chunks (*.jsonl.gz) of the hour before, the hour and the hour after (the prefetch opens about
120 s before W, the linger closes about 10 s after W + 300).  Writes nothing; prints one JSON object per hour.
Usage: python3 -I m5_windows.py RAW_NAMESPACE_DIR YYYYMMDDHH [YYYYMMDDHH ...]"""
from __future__ import annotations

import base64
import datetime as dt
import glob
import gzip
import json
import os
import sys

SPAN_S, EDGE_S = 300, 5
QUIET = {"msg", "open", "close", "sent", "ping", "ctrl_pong", "pong"}
LOSS_EVENTS = ("overflow_invalid_interval", "write_failure_invalid_interval")      # = raw_replay.LOSS_EVENTS
CONTROL_TEXT = ("PING", "PONG", "{}", "")                                         # raw_replay.CONTROL_TEXT and ""


def hour_ts(h: str) -> int:
    return int(dt.datetime.strptime(h, "%Y%m%d%H").replace(tzinfo=dt.timezone.utc).timestamp())


def hour_str(t: int) -> str:
    return dt.datetime.fromtimestamp(t, dt.timezone.utc).strftime("%Y%m%d%H")


def chunks(ns_dir: str, stream: str, hours: list[str]) -> list[str]:
    out = []
    for h in hours:
        out += glob.glob(os.path.join(ns_dir, "session_*", f"{stream}_*_{h}_*.jsonl.gz"))
    return sorted(out)


def classify(env: dict) -> tuple[str, list[str]]:
    """('books', asset ids of its book events) | ('control', []) | ('invalid', [why])."""
    p = env.get("p")
    if env.get("pt") == "b64":
        try:
            p = base64.b64decode(p).decode("utf-8")
        except (ValueError, UnicodeDecodeError):
            return "invalid", ["undecodable_message"]
    if not isinstance(p, str):
        return "invalid", ["unparseable_message"]
    if p in CONTROL_TEXT:
        return "control", []
    if '"book"' not in p:                       # fast path: still a valid JSON message, or not?
        try:
            json.loads(p)
        except ValueError:
            return "invalid", ["unparseable_message"]
        return "books", []
    try:
        d = json.loads(p)
    except ValueError:
        return "invalid", ["unparseable_message"]
    return "books", [str(e.get("asset_id")) for e in (d if isinstance(d, list) else [d])
                     if isinstance(e, dict) and e.get("event_type") == "book"]


def loss_intervals(files: list[str]) -> dict:
    """session -> [{first_o, last_o, first_t, last_t, why}] of the recorded pm loss intervals."""
    out: dict = {}
    for path in files:
        with gzip.open(path, "rt", encoding="utf-8") as fh:
            for line in fh:
                if "_invalid_interval" not in line:
                    continue
                e = json.loads(line)
                try:
                    r = json.loads(e["p"]) if isinstance(e.get("p"), str) else e.get("p")
                except ValueError:
                    continue
                if not isinstance(r, dict) or r.get("event") not in LOSS_EVENTS:
                    continue
                if r.get("stream") != "pm" and not (r.get("dropped_by_stream") or {}).get("pm"):
                    continue
                out.setdefault(e["s"], []).append({
                    "first_o": r.get("first_o"), "last_o": r.get("last_o"),
                    "first_t": r.get("first_t", r.get("first_drop_t", e["t"])),
                    "last_t": r.get("last_t", r.get("last_drop_t", e["t"])), "why": r["event"]})
    return out


def collect(files: list[str], feeds: set[str]) -> dict:
    """feed -> {"epochs": {(session, epoch): {...}}, "markers": [...]}."""
    out: dict = {f: {"epochs": {}, "markers": []} for f in feeds}
    for path in files:
        with gzip.open(path, "rt", encoding="utf-8") as fh:
            for line in fh:
                if '"f":"PM:btc-updown-5m-' not in line:
                    continue
                e = json.loads(line)
                f = e.get("f")
                if f not in out:
                    continue
                ep = out[f]["epochs"].setdefault((e["s"], e["e"]), {"open": None, "close": None, "last": None,
                                                                    "tokens": None, "events": [], "msgs": 0})
                t, k = e["t"], e["k"]
                ep["last"] = t if ep["last"] is None else max(ep["last"], t)
                if k == "open":
                    ep["open"] = t if ep["open"] is None else min(ep["open"], t)
                elif k == "close":
                    ep["close"] = t if ep["close"] is None else min(ep["close"], t)
                elif k == "sent":
                    try:
                        ids = json.loads(e["p"]).get("assets_ids")
                    except (ValueError, AttributeError):
                        ids = None
                    if ep["tokens"] is None and isinstance(ids, list):
                        ep["tokens"] = [str(x) for x in ids]
                elif k == "msg":
                    ep["msgs"] += 1
                    kind, xs = classify(e)
                    if kind == "books":
                        for a in xs:
                            ep["events"].append((t, e["o"], "book", a))
                    elif kind == "invalid":
                        ep["events"].append((t, e["o"], "invalid", xs[0]))
                elif k not in QUIET:
                    out[f]["markers"].append({"t": t, "kind": k, "session": e["s"], "epoch": e["e"]})
    return out


def blocked(iv: dict, t: float, o: int) -> bool:
    """True when a snapshot at (t, o) lies inside loss interval iv (it cannot make a book valid)."""
    if iv["first_t"] is None or t < iv["first_t"]:
        return False
    if iv["last_o"] is not None:
        return o <= iv["last_o"]
    return iv["last_t"] is None or t <= iv["last_t"]


def epoch_reject(ep: dict) -> str | None:
    if ep["open"] is None:
        return "no open record"
    toks = ep["tokens"]
    if not toks or len(toks) != 2 or len(set(toks)) != 2:
        return "no subscription record with two distinct asset ids"
    return None


def covered(ep: dict, losses: list[dict]) -> list[tuple]:
    """[(start, end, end_marked, why, end_inclusive)]: the spans in which both subscribed tokens' books are valid.
    A span ended by an invalidation excludes its end (the book is invalid at that instant; QMS #194r1); a span ended
    by the epoch's close or last record includes it."""
    end_marked = ep["close"] is not None
    end_t = ep["close"] if end_marked else ep["last"]
    tl = [(t, 1, o, kind, x) for t, o, kind, x in ep["events"]]
    tl += [(iv["first_t"], 0, -1, "loss", iv["why"]) for iv in losses
           if iv["first_t"] is not None and ep["open"] <= iv["first_t"] <= end_t]
    tl.sort(key=lambda r: (r[0], r[1], r[2]))
    valid = {tok: False for tok in ep["tokens"]}
    out, start = [], None
    for t, _, o, kind, x in tl:
        if t > end_t:
            break
        if kind == "book":
            if x not in valid or any(blocked(iv, t, o) for iv in losses):
                continue
            was = all(valid.values())
            valid[x] = True
            if not was and all(valid.values()):
                start = t
        else:                                                   # a loss start or an invalid message: all invalid
            if all(valid.values()) and start is not None and t > start:
                out.append((start, t, True, kind if kind == "loss" else x, False))
            valid = {tok: False for tok in valid}
            start = None
    if start is not None and all(valid.values()) and end_t > start:
        out.append((start, end_t, end_marked, "close" if end_marked else "no_close", True))
    return out


def judge(w: int, rec: dict, losses: dict) -> dict:
    r0, r1 = w + EDGE_S, w + SPAN_S - EDGE_S
    ivals, rejected = [], []
    for (sess, epoch), ep in rec["epochs"].items():
        why = epoch_reject(ep)
        if why is not None:
            rejected.append({"session": sess, "epoch": epoch, "reason": why})
            continue
        ivals += covered(ep, losses.get(sess, []))
    ivals.sort()
    merged: list[list] = []                                     # [start, end, end_marked, why, end_inclusive]
    for a, b, m, why, incl in ivals:
        if merged and a <= merged[-1][1]:
            if b > merged[-1][1]:
                merged[-1][1:] = [b, m, why, incl]
            elif b == merged[-1][1] and incl and not merged[-1][4]:
                merged[-1][1:] = [b, m, why, incl]
        else:
            merged.append([a, b, m, why, incl])

    def at(x: float) -> bool:
        return any(a <= x < b or (x == b and incl) for a, b, _, _, incl in merged)

    holes, cur, cur_m, cur_why = [], r0, None, "start"
    for a, b, m, why, _incl in merged:
        if b < r0:
            continue
        if a > cur and cur < r1:
            holes.append({"from_s": round(cur - w, 3), "to_s": round(min(a, r1) - w, 3),
                          "marked": cur_m is True and cur > r0, "after": cur_why})
        if b > cur:
            cur, cur_m, cur_why = b, m, why
        if cur >= r1:
            break
    if cur < r1:
        holes.append({"from_s": round(cur - w, 3), "to_s": round(r1 - w, 3), "marked": False, "after": cur_why})
    usable = at(r0) and at(r1) and all(h["marked"] for h in holes)
    return {"window_ts": w, "feed": f"PM:btc-updown-5m-{w}", "usable": usable,
            "valid_at_start_plus_5": at(r0), "valid_at_end_minus_5": at(r1),
            "covered_from_s": round(merged[0][0] - w, 3) if merged else None,
            "covered_until_s": round(max(x[1] for x in merged) - w, 3) if merged else None,
            "holes_in_required_interval": holes, "epochs": len(rec["epochs"]), "epochs_rejected": rejected,
            "msgs": sum(ep["msgs"] for ep in rec["epochs"].values()), "markers": rec["markers"]}


def check_hour(ns_dir: str, h: str) -> dict:
    h0 = hour_ts(h)
    hours = [hour_str(h0 - 3600), h, hour_str(h0 + 3600)]
    wins = [h0 + SPAN_S * k for k in range(12)]
    feeds = {f"PM:btc-updown-5m-{w}" for w in wins}
    data = collect(chunks(ns_dir, "pm", hours), feeds)
    losses = loss_intervals(chunks(ns_dir, "ctrl", hours))
    rows = [judge(w, data[f"PM:btc-updown-5m-{w}"], losses) for w in wins]
    return {"hour": h, "windows": rows, "usable": sum(r["usable"] for r in rows),
            "not_usable": [r["window_ts"] for r in rows if not r["usable"]],
            "pm_loss_intervals": sum(len(v) for v in losses.values())}


def main(argv: list[str]) -> int:
    if len(argv) < 2:
        print(__doc__, file=sys.stderr)
        return 1
    for h in argv[1:]:
        print(json.dumps(check_hour(argv[0], h), separators=(",", ":")))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
