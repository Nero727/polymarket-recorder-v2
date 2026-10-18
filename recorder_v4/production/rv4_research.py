"""rv4_research.py -- the enforced research reader, part 1: the `book_m` use (DESIGN_RESEARCH_READY.md C1-C5, E3-E4;
QMS #139r2).  The only supported read path for research datasets built from recorder v4.

Roots: the label's evidence keys are "<root>:<relative path>"; the caller maps the roots seg, cov, raw and seals to
its copies (on the box: the producer's own directories).

select(label_dir, roots, start_ts, end_ts, use="book_m", as_of=None) -> list of items, one per expected
(window, session, leg), plus one per window with no item (not_captured, unknown or invalid):
  - every 15-minute window starting in [start_ts, end_ts) is enumerated from the calendar, independently of the
    producer (E4).  A window whose hour has no label is `unknown`; a window no session captured is `not_captured`;
  - the newest label version of the hour is authoritative.  If it is unreadable or fails validation (tool, rule,
    hour, version, the supersession chain), the hour's windows are `invalid` -- never a fallback to an older version
    (E3);
  - the C4 predicate is recomputed from the label's recorded input states, never from a stored boolean.  Precedence
    (C3): invalid > missing (`unknown`) > stale > failed (`not_eligible`) > passed (`eligible`);
  - freshness (C5), current mode: every local evidence key of the label's generation is re-hashed.  A changed,
    vanished or newly present file, or a segments result of the hour that the generation lacks, makes the hour's items
    `stale`.  The Drive seal md5 is not re-checked (seals on Drive are uploaded with --immutable);
  - historical mode (as_of is a dict {hour: label sha256}, possibly empty): every requested hour must be pinned; an
    unpinned hour -- or a pin that is not a 64-hex sha256 string (None, empty, malformed) -- gives `unknown` items
    (never the newest label); a pinned label is read without the freshness check;
    every item is marked mode `historical`, never `current` (QMS #142 R1).  as_of=None is current mode;
  - freshness applies to every item of an hour, including `not_captured` windows: a changed seal or a new result can
    reveal capture, so a stale hour never asserts `not_captured` (R2).
events(item, roots, override=None) yields C2 blocks:
  - for every admitted segment of the leg intersecting W, in position order:
    {"kind": "reset"};
    the anchoring snapshot (the event at the segment's start position) as `init`;
    the events from it up to W's start (`init`);
    the events inside W (`data`), up to the segment's end or W's end;
  - every event is yielded once, and book state never carries across a block;
  - positions: an event (o, i) belongs to [start, end) by (o, i) order, with i = -1 before an envelope's first event
    and i = None after its last; a loss-ended segment ends after the envelope of its loss-onset bound;
  - W membership is by the envelope's monotonic m in [m0, m1).  Only events touching the leg's asset are yielded (a
    book for it, or a price_change with a change for it);
  - every pm chunk of the view is verified against the label's bound gz_sha256 before it is read.  A mismatch, a
    missing chunk, or an anchoring snapshot that is not a book of the asset raises IntegrityError;
  - a non-eligible item raises NotEligible unless override=Override(reason) is given.
export(dest_dir, items, roots, override=None) writes events.jsonl.gz and manifest.json (E4).  An export with an
override is `status: nonconforming`, and its file names end in .nonconforming.
"""
from __future__ import annotations

import calendar
import gzip
import hashlib
import io
import json
import math
import re
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator, Optional

RULE = "r2"
USES = ("book_m",)
WINDOW_S = 900
LABEL_RE = re.compile(r"^eligibility_(?P<hour>\d{10})_v(?P<k>[1-9]\d*)\.json$")
SHA_RE = re.compile(r"[0-9a-f]{64}")
STATE_OF_INPUT = {"invalid": "invalid", "missing": "unknown", "failed": "not_eligible", "passed": "eligible"}
PRECEDENCE = ("invalid", "unknown", "stale", "not_eligible", "eligible")


class NotEligible(Exception):
    pass


class IntegrityError(Exception):
    pass


@dataclass(frozen=True)
class Override:
    reason: str


def sha256(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as fh:
        for b in iter(lambda: fh.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def resolve(roots: dict, key: str) -> Path:
    name, _, rel = key.partition(":")
    if name not in roots or not rel:
        raise IntegrityError(f"evidence key {key!r} names no known root")
    return Path(roots[name]) / rel


def windows_between(start_ts: float, end_ts: float) -> list:
    w = int(math.ceil(start_ts / WINDOW_S)) * WINDOW_S
    out = []
    while w < end_ts:
        out.append(w)
        w += WINDOW_S
    return out


def hour_of(w: int) -> str:
    return time.strftime("%Y%m%d%H", time.gmtime(w))


def versions(label_dir: Path, hour: str) -> list:
    out = []
    for p in Path(label_dir).glob(f"eligibility_{hour}_v*.json"):
        m = LABEL_RE.match(p.name)
        if m:
            out.append((int(m.group("k")), p))
    return sorted(out)


def valid_label(doc, hour: str, k: int, prev: Optional[Path]) -> Optional[str]:
    """None, or why the label is invalid."""
    if not isinstance(doc, dict):
        return "not an object"
    if doc.get("tool") != "eligibility.py" or doc.get("rule_version") != RULE:
        return "tool or rule version"
    if doc.get("hour") != hour or doc.get("version") != k:
        return "hour or version does not match the file name"
    if not isinstance(doc.get("windows"), list) or not isinstance(doc.get("evidence_generation"), dict):
        return "windows or evidence generation missing"
    sup = doc.get("supersedes")
    if k == 1:
        if sup is not None:
            return "v1 supersedes something"
    elif prev is None or not isinstance(sup, dict) or sup.get("file") != prev.name or sup.get("sha256") != sha256(prev):
        return "the supersession chain does not match the previous version"
    return None


def label_for(label_dir: Path, hour: str, as_of: Optional[str] = None) -> tuple:
    """(state, doc, path, sha256): state ok, absent or invalid (with the reason in doc)."""
    vs = versions(label_dir, hour)
    if as_of is not None:
        for i, (k, p) in enumerate(vs):
            if sha256(p) == as_of:
                vs = vs[:i + 1]
                break
        else:
            return "absent", {"reason": "no label with that sha256"}, None, None
    if not vs:
        return "absent", None, None, None
    k, p = vs[-1]
    try:
        doc = json.loads(p.read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        return "invalid", {"reason": f"unreadable ({type(e).__name__})"}, p, None
    why = valid_label(doc, hour, k, vs[-2][1] if len(vs) > 1 else None)
    if why:
        return "invalid", {"reason": why}, p, sha256(p)
    return "ok", doc, p, sha256(p)


def stale_keys(doc: dict, roots: dict, hour: str) -> list:
    """C5 current mode: evidence keys that changed, vanished or appeared, and segments results the generation lacks."""
    out = []
    gen = doc["evidence_generation"]
    for key, rec in gen.items():
        if key.startswith("drive:"):
            continue
        p = resolve(roots, key)
        cur = sha256(p) if p.exists() else None
        if (rec.get("sha256") if isinstance(rec, dict) else None) != cur:
            out.append(key)
    seg = Path(roots["seg"])
    for p in seg.glob(f"session_*/segments_*_{hour}*.json"):
        if p.name.endswith(".g10.json"):
            continue
        key = f"seg:{p.relative_to(seg).as_posix()}"
        if key not in gen:
            out.append(key)
    return out


def worst(states: list) -> str:
    return min(states, key=PRECEDENCE.index) if states else "eligible"


def evaluate(win: dict, leg: str) -> tuple:
    """(state, reasons) of book_m for (W, L), recomputed from the recorded input states (C3, C4)."""
    states, reasons = [], []
    for x in win.get("inputs") or []:
        s = STATE_OF_INPUT.get(x.get("state"), "invalid")
        states.append(s)
        if s != "eligible":
            reasons.append({"input": x.get("kind"), "file": x.get("file"), "state": x.get("state"),
                            "detail": x.get("detail")})
    kinds = {x.get("kind") for x in win.get("inputs") or []}
    for need in ("segments_result", "coverage_dev", "seal"):
        if need not in kinds:
            states.append("invalid")
            reasons.append({"input": need, "state": "absent from the label"})
    lg = (win.get("legs") or {}).get(leg)
    if lg is None:
        if "segments_result" in kinds and all(x.get("state") == "passed" for x in win["inputs"]
                                              if x.get("kind") == "segments_result"):
            states.append("invalid")
            reasons.append({"input": "legs", "state": f"leg {leg} absent from a passed result"})
    else:
        a = (lg.get("admitted") or {}).get("state")
        s = STATE_OF_INPUT.get(a, "invalid")
        states.append(s)
        if s != "eligible":
            reasons.append({"input": "admitted", "state": a})
    return worst(states), reasons


def select(label_dir, roots: dict, start_ts: float, end_ts: float, use: str = "book_m",
           as_of: Optional[dict] = None) -> list:
    if use not in USES:
        raise ValueError(f"use {use!r} is not supported in rule {RULE} (supported: {', '.join(USES)})")
    historical = as_of is not None                                    # one mode decision (R1)
    if historical and not isinstance(as_of, dict):
        raise ValueError("as_of must be a dict {hour: label sha256}")
    items, cache = [], {}
    for w in windows_between(start_ts, end_ts):
        hour = hour_of(w)
        if hour not in cache:
            pin = as_of.get(hour) if historical else None
            if historical and not (isinstance(pin, str) and SHA_RE.fullmatch(pin)):   # #142r1: a valid pin, or nothing
                cache[hour] = ("unpinned", {"reason": "historical read without a valid sha256 pin for this hour",
                                            "pin": repr(pin)[:80]}, None, None, [])
            else:
                st, doc, p, h = label_for(Path(label_dir), hour, pin)
                stale = stale_keys(doc, roots, hour) if st == "ok" and not historical else []
                cache[hour] = (st, doc, p, h, stale)
        st, doc, p, h, stale = cache[hour]
        base = {"window_ts": w, "hour": hour, "use": use, "label_file": p.name if p else None, "label_sha256": h,
                "label_version": (doc or {}).get("version") if st == "ok" else None,
                "mode": "historical" if historical else "current"}
        if st != "ok":
            items.append({**base, "session": None, "leg": None,
                          "state": "invalid" if st == "invalid" else "unknown", "reasons": [{"label": st, "detail": doc}]})
            continue
        fresh_reason = [{"freshness": "evidence changed since the label", "keys": stale[:20]}] if stale else []
        wins = [x for x in doc["windows"] if x.get("window_ts") == w]
        if w in (doc.get("not_captured_windows") or []) and not wins:
            items.append({**base, "session": None, "leg": None, "state": "stale" if stale else "not_captured",
                          "reasons": fresh_reason})                    # R2: freshness before "no capture"
            continue
        if not wins:
            items.append({**base, "session": None, "leg": None, "state": "invalid",
                          "reasons": [{"label": "the window is neither covered nor not_captured"}]})
            continue
        for win in wins:
            for leg in ("UP", "DN"):
                state, reasons = evaluate(win, leg)
                if stale and PRECEDENCE.index("stale") < PRECEDENCE.index(state):
                    state = "stale"
                    reasons = reasons + fresh_reason
                items.append({**base, "session": win.get("session"), "leg": leg, "state": state, "reasons": reasons,
                              "_win": win, "_doc": doc})
    return items


def touches(ev: dict, asset: str) -> bool:
    if str(ev.get("event_type") or ev.get("type")) == "book":
        return str(ev.get("asset_id")) == asset
    if str(ev.get("event_type") or ev.get("type")) == "price_change":
        return any(str(c.get("asset_id")) == asset for c in ev.get("price_changes") or [] if isinstance(c, dict)) \
            or str(ev.get("asset_id")) == asset
    return False


def pos(o: int, i) -> tuple:
    return (o, math.inf if i is None else i)


def feed_events(chunks: list, raw_session: Path, feed: str) -> Iterator[tuple]:
    """(envelope, index, event) of the feed's msg envelopes in ordinal order, from the verified pm chunks."""
    import base64
    for c in sorted((c for c in chunks if str(c.get("file", "")).startswith("pm_")), key=lambda c: c["file"]):
        p = raw_session / c["file"]
        try:
            data = p.read_bytes()                                     # read once: verified and parsed bytes agree
        except OSError:
            raise IntegrityError(f"chunk {c['file']} is missing")
        if hashlib.sha256(data).hexdigest() != c.get("gz_sha256"):
            raise IntegrityError(f"chunk {c['file']} does not match the label's bound gz_sha256")
        needle = f'"f":"{feed}"'
        with gzip.open(io.BytesIO(data), "rt", encoding="utf-8") as fh:
            for line in fh:
                if needle not in line:
                    continue
                env = json.loads(line)
                if env.get("f") != feed or env.get("k") != "msg":
                    continue
                payload = base64.b64decode(env["p"]).decode("utf-8") if env.get("pt") == "b64" else env["p"]
                try:
                    data = json.loads(payload)
                except (ValueError, TypeError):
                    continue
                for idx, ev in enumerate(data if isinstance(data, list) else [data]):
                    if isinstance(ev, dict):
                        yield env, idx, ev


def events(item: dict, roots: dict, override: Optional[Override] = None) -> Iterator[dict]:
    """One pass over the verified pm chunks of the view, walking the admitted segments in position order."""
    if item.get("state") != "eligible" and override is None:
        raise NotEligible(f"{item.get('window_ts')} {item.get('session')} {item.get('leg')}: {item.get('state')}")
    win = item.get("_win")
    if not win:
        raise NotEligible("the item has no window record")
    leg = win["legs"][item["leg"]]
    asset = leg["asset"]
    segs = sorted((leg.get("admitted") or {}).get("segments") or [],
                  key=lambda x: pos(x["start"]["o"], x["start"]["i"]))
    if not segs:
        return
    m0, m1 = int(win["mapped"]["m0"]), int(win["mapped"]["m1"])
    raw_session = Path(roots["raw"]) / f"session_{win['session']}"
    j, started = 0, False
    start, end = pos(segs[0]["start"]["o"], segs[0]["start"]["i"]), pos(segs[0]["end"]["o"], segs[0]["end"]["i"])
    for env, idx, ev in feed_events(win.get("view_chunks") or [], raw_session, segs[0]["feed"]):
        p = (env["o"], idx)
        while j < len(segs) and p >= end:                             # the current segment is over
            if not started:
                raise IntegrityError(f"no anchoring snapshot at {start}")
            j, started = j + 1, False
            if j < len(segs):
                start, end = pos(segs[j]["start"]["o"], segs[j]["start"]["i"]), pos(segs[j]["end"]["o"],
                                                                                    segs[j]["end"]["i"])
        if j >= len(segs) or env["m"] >= m1:
            break
        if p < start or env.get("e") != segs[j]["epoch"]:
            continue
        if not started:
            if p != start or str(ev.get("event_type") or ev.get("type")) != "book" \
                    or str(ev.get("asset_id")) != asset:
                raise IntegrityError(f"the event at {p} is not the anchoring book snapshot at {start}")
            started = True
            yield {"kind": "reset", "segment": segs[j]}
            yield {"kind": "init", "o": env["o"], "i": idx, "t": env["t"], "m": env["m"], "event": ev, "anchor": True}
            continue
        if touches(ev, asset):
            yield {"kind": "init" if env["m"] < m0 else "data", "o": env["o"], "i": idx, "t": env["t"],
                   "m": env["m"], "event": ev}
    if j < len(segs) and not started or j + 1 < len(segs):
        raise IntegrityError(f"{len(segs) - j - (1 if started else 0)} admitted segment(s) not found in the chunks")


def export(dest_dir, items: list, roots: dict, override: Optional[Override] = None) -> dict:
    dest = Path(dest_dir)
    dest.mkdir(parents=True, exist_ok=True)
    suffix = ".nonconforming" if override else ""
    ev_path, man_path = dest / f"events.jsonl.gz{suffix}", dest / f"manifest.json{suffix}"
    read, excluded = [], []
    with gzip.open(ev_path, "wt", encoding="utf-8") as out:
        for it in items:
            if it.get("leg") is None or (it["state"] != "eligible" and override is None):
                excluded.append({k: it.get(k) for k in ("window_ts", "session", "leg", "state", "reasons")})
                continue
            n = 0
            for rec in events(it, roots, override):
                out.write(json.dumps({"window_ts": it["window_ts"], "session": it["session"], "leg": it["leg"],
                                      **rec}, default=str) + "\n")
                n += 1
            read.append({k: it.get(k) for k in ("window_ts", "session", "leg", "state", "label_file", "label_sha256",
                                                "label_version", "mode")}
                        | {"records": n, "admitted_segments": (it["_win"]["legs"][it["leg"]].get("admitted") or {})
                           .get("segments"), "view_chunks": it["_win"].get("view_chunks")})
    manifest = {"tool": "rv4_research.py", "tool_sha256": sha256(Path(__file__)), "rule_version": RULE,
                "use": items[0]["use"] if items else None, "time_domain": "D_m (session CLOCK_MONOTONIC ns)",
                "status": "nonconforming" if override else "conforming",
                "override": override.reason if override else None,
                "read_mode": sorted({it.get("mode") for it in items}),
                "pinned_generations": {it["hour"]: it["label_sha256"] for it in items if it.get("label_sha256")},
                "windows": [{k: it.get(k) for k in ("window_ts", "session", "leg", "state", "label_file",
                                                    "label_version")} for it in items],
                "read": read, "excluded": excluded, "events_file": ev_path.name, "made_at": time.time()}
    man_path.write_text(json.dumps(manifest, indent=1, default=str))
    return manifest
