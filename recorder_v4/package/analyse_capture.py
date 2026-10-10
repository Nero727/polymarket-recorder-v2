"""analyse_capture.py -- acceptance analysis of one recorder v4 capture (ONBOX_ACCEPTANCE_V4.md).

usage: python analyse_capture.py <legacy out-dir> <raw session dir> [--profile public|reference] [--stdout FILE]
                                 [--expect-drop-test] [--min-age-for-outcome-s 1800] [--g9-env-file FILE]
  --g9-env-file reads the POLY_API_* values for G9 in-process from FILE instead of the environment (revision 6b,
  QMS #104r2 F3: e.g. the public dummy canary file written by rv4_tools.py canary-env).

Revision 3 (QMS #101 R6).  Every gate returns PASS, FAIL or NA with its evidence and a bounded meaning:
  G1  integrity: a one-to-one correspondence between finalised chunks and complete manifests, in both directions;
      hashes, line counts and session / stream / build bindings; no unexpected file; session marked clean.
  G2  accounting: every record bound to this session, stream and build; ordinals unique; written + lost ==
      issued; per-stream sink accounting closes; workers stopped; nothing queued, in flight or pending.
  G3  pins and configuration: source hashes equal the package; m15 only; legacy and raw configuration agree.
  G4  legacy compatibility: the ACTUAL legacy measurement rows (PM book incl. keepalives, PM trades, BIN, CB,
      parse errors) equal their deterministic projection from the raw messages under the recorded throttle /
      depth and keepalive schedule; v3 and v4 handlers agree; no keepalive is unplaceable (a clock-contradicted
      or unmatched placement FAILS G4 even when the row multisets agree); lifecycle rows are excluded and counted.
  G5  book replay: replay ran with every loss interval applied; exclusions under the declared rule are listed.
  G6  feeds: every expected feed present; with --expect-drop-test every feed active at the forced drop shows a
      new epoch and its recovery (PM book snapshot, spot message, both reference channels); the reference feed
      is qualified per channel on the raw frames over the WHOLE session (exact source on every frame, a
      `subscribed` acknowledgement in every epoch with frames, no gap from first open to session stop above the
      stale limit, never unavailable) or explicitly disabled.
  G7  metadata coverage: content-valid Gamma and CLOB observations at feed start, after every PM reconnect, at
      most 2 x refresh apart while the window is active, and at window end when the window was reaped.
  G8  outcomes: a market old enough is PASS only when final with block-bound chain evidence; an accounted
      pending/deferred market makes the gate NA (not proven), an unaccounted one FAIL.
  G9  secrets: credential values from the environment absent from every artifact: all textual forms in the raw
      bytes, and the plain value in every decoded JSON string (documents, lines, raw payloads incl. base64), so
      partial escaping cannot hide it; NA without values.
Revision 6 (QMS #103 / #103r1):
  G6  also: every PM market connection epoch (primary, and the pilot backup when enabled) that lasted >= 25 s shows
      the application heartbeat -- text PING sends (opcode text) at the configured cadence and text PONG replies;
      every --drop-plan forced reconnect shows a new epoch and recovery on each targeted feed; reconnect timings
      (close -> next open -> first book) are reported per epoch.
  G7  also: content-valid /clob-markets observations at the same triggers (when enabled); the namespace market
      registry holds every captured market with this session's capture span, both assets and a backfill status.
  G10 REST/WS sampled state agreement (book_verify.py), mandatory when the REST verifier ran (--book-poll-s > 0):
      FAIL on wrong identity, an open poll ledger, unaccounted lifecycle triggers, lost book evidence or any
      comparable mismatch; NA (INCOMPLETE) below two fully captured windows or the coverage floors.
Overall: FAIL if any gate fails; INCOMPLETE if a gate that the declared profile makes mandatory is NA; PASS only
when every mandatory gate passed.  Exit code 0 PASS, 1 FAIL, 2 INCOMPLETE.  Profiles: `public` (reference feed
disabled; G9 not mandatory) and `reference` (reference feed enabled and qualified; G9 mandatory).
"""
from __future__ import annotations

import gzip
import hashlib
import importlib.util
import json
import os
import sys
from collections import Counter, defaultdict
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import raw_capture  # noqa: E402
import raw_replay as rr  # noqa: E402
import book_verify  # noqa: E402  (revision 6, G10)

V4_SOURCES = ("recorder_v4_proposed.py", "raw_capture.py", "ref_meta_outcome.py", "book_poller.py")
PM_SRCS = ("PM_BOOK", "PM_TRADE", "PM_TRADE_REJECT")
CFG_KEYS = ("pm_throttle_ms", "depth_n", "spot_throttle_ms", "book_keepalive_s")
REF_CHANNELS = ("price.crypto", "price.crypto.twap")


def _load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _legacy_rows(legacy_dir: Path, legacy_session: str | None) -> list[dict]:
    rows = []
    pattern = f"recorder_{legacy_session}_*.jsonl*" if legacy_session else "recorder_*.jsonl*"
    for f in sorted(legacy_dir.glob(pattern)):
        opener = gzip.open if f.suffix == ".gz" else open
        with opener(f, "rt", encoding="utf-8") as fh:
            rows.extend(json.loads(x) for x in fh if x.strip())
    return rows


RECEIVE_POLICY_EVENTS = ("invalid_utf8_text", "fragmented_message_opcode_unknown", "reassembly_opcode_patch")
HB_TOL_S = 1.0          # revision 6b (QMS #104 P6): declared heartbeat scheduling tolerance (the sender polls every
                        # 0.1 s; interpreter / OS scheduling); a prospective qualification parameter


def heartbeat_cadence(open_m: int, end_m: int, ping_ms: list, pongs: int, opcode_text: bool, interval_s: float,
                      censored_end: bool) -> dict:
    """The application heartbeat of one connection epoch, checked on the recorded monotonic send times: the first
    TEXT PING at most min(5, interval/2) + tolerance after the open, consecutive sends at most interval + tolerance
    apart, the last send at most interval + tolerance before the epoch end (a censored end -- no recorded close --
    is the feed's last record), a text PONG for every PING but the last, and opcode text throughout."""
    dur = (end_m - open_m) / 1e9
    first_lim, gap_lim = min(5.0, interval_s / 2.0) + HB_TOL_S, interval_s + HB_TOL_S
    pts = sorted(ping_ms)
    gaps = [(b - a) / 1e9 for a, b in zip(pts, pts[1:])]
    first = (pts[0] - open_m) / 1e9 if pts else None
    tail = (end_m - pts[-1]) / 1e9 if pts else dur
    problems = []
    if dur > first_lim:
        if first is None or first > first_lim:
            problems.append(f"first PING {first if first is None else round(first, 3)} s after the open (limit {first_lim})")
        if gaps and max(gaps) > gap_lim:
            problems.append(f"PING gap {round(max(gaps), 3)} s (limit {gap_lim})")
        if tail > gap_lim:
            problems.append(f"no PING in the last {round(tail, 3)} s (limit {gap_lim})")
    if pongs < len(pts) - 1:
        problems.append(f"{pongs} text PONGs for {len(pts)} PINGs")
    if not opcode_text:
        problems.append("a PING was not sent as a TEXT frame")
    return {"seconds": round(dur, 3), "text_pings": len(pts), "text_pongs": pongs, "first_s": first,
            "max_gap_s": max(gaps) if gaps else None, "tail_s": round(tail, 3), "censored_end": censored_end,
            "tolerance_s": HB_TOL_S, "ok": not problems, "problems": problems}


def gate(ok, **evidence) -> dict:
    return {"result": "NA" if ok is None else ("PASS" if ok else "FAIL"), **evidence}


def _secret_forms(values: list[str]) -> list[str]:
    bs = chr(92)
    forms = set()
    for v in values:
        j = json.dumps(v)[1:-1]
        forms.update({v, j, j.replace("/", bs + "/"), v.replace("/", bs + "/"),
                      "".join(bs + "u%04x" % ord(c) for c in v)})
    return sorted(forms, key=len, reverse=True)


def _holds_any(obj, vals: list[str]) -> bool:
    """A decoded JSON value holds a credential value in any string (key or value)."""
    if isinstance(obj, str):
        return any(v in obj for v in vals)
    if isinstance(obj, dict):
        return any(_holds_any(k, vals) or _holds_any(v, vals) for k, v in obj.items())
    if isinstance(obj, list):
        return any(_holds_any(v, vals) for v in obj)
    return False


def _payload_json(e: dict):
    p = raw_capture.decode_payload(e)
    if isinstance(p, bytes):
        p = p.decode("utf-8", "replace")
    try:
        return json.loads(p)
    except (ValueError, TypeError):
        return None


def analyse(legacy_dir: str, session_dir: str, stdout_file: str | None, expect_drop: bool,
            min_age_outcome_s: float, profile: str = "public", g9_values: list | None = None) -> dict:
    sd, ld = Path(session_dir), Path(legacy_dir)
    smf = json.loads((sd / "session_manifest.json").read_text(encoding="utf-8"))
    fin = smf.get("final_sink_status") or {}
    session = smf.get("raw_session") or sd.name[len("session_"):]
    build = smf.get("build")
    args = smf.get("args", {})
    G: dict[str, dict] = {}
    quals: list[str] = []

    # ---- G1 integrity: artifacts <-> manifests, both directions
    files = sorted(sd.iterdir())
    gz_files = {p.name for p in files if p.is_file() and p.name.endswith(".jsonl.gz")}
    problems, mans = [], {}
    for p in files:
        if p.is_file() and p.name.endswith(".manifest.json"):
            try:
                mans[p.name] = json.loads(p.read_text(encoding="utf-8"))
            except ValueError:
                problems.append(f"{p.name}: unreadable manifest")
    referenced = Counter()
    for name, man in sorted(mans.items()):
        if man.get("status") != "complete" or name.endswith(".failed.manifest.json"):
            problems.append(f"{name}: status {man.get('status')}")
        g = man.get("gz")
        if g != name[:-len(".manifest.json")] + ".jsonl.gz" or g not in gz_files:
            problems.append(f"{name}: names artifact {g!r}, which is missing or not its own")
            continue
        referenced[g] += 1
        if man.get("session") != session or man.get("build") != build or man.get("stream") != g.split("_")[0]:
            problems.append(f"{name}: session/build/stream binding differs")
        data = (sd / g).read_bytes()
        raw = gzip.decompress(data)
        if (hashlib.sha256(data).hexdigest() != man.get("gz_sha256") or hashlib.sha256(raw).hexdigest() != man.get("raw_sha256")
                or raw.count(b"\n") != man.get("raw_lines")):
            problems.append(f"{name}: hash or line count differs")
    for g in sorted(gz_files):
        if referenced[g] != 1:
            problems.append(f"{g}: referenced by {referenced[g]} manifests")
    allowed = gz_files | set(mans) | {"session_manifest.json"}
    unexpected = sorted(p.name for p in files if p.name not in allowed)
    G["G1_integrity"] = gate(not problems and not unexpected and bool(mans) and smf.get("clean") is True,
                             manifests=len(mans), artifacts=len(gz_files), problems=problems[:20],
                             unexpected_files=unexpected, session_clean=smf.get("clean"))

    # ---- G2 accounting
    streams = {s: list(rr.iter_envelopes(sd, s)) for s in raw_capture.STREAMS}
    bad_binding = Counter()
    ords: list[int] = []
    for s, envs in streams.items():
        for e in envs:
            ords.append(e["o"])
            if e.get("s") != session or e.get("st") != s or e.get("b") != build or e.get("v") != raw_capture.ENVELOPE_VERSION:
                bad_binding[s] += 1
    lost = sum(sum((fin.get(k) or {}).values()) for k in ("dropped", "unwritten", "rejected_after_close"))
    issued = fin.get("ordinal")
    ord_ok = len(ords) == len(set(ords)) and issued is not None and len(ords) + lost == issued
    acc = fin.get("accounting") or {}
    per = {}
    for s in sorted(set(acc) | {k for k, v in streams.items() if v}):
        per[s] = {**acc.get(s, {}), "written": (fin.get("written") or {}).get(s, 0), "records_in_files": len(streams.get(s, []))}
        per[s]["files_match_written"] = per[s]["written"] == per[s]["records_in_files"]
    ok2 = (not bad_binding and ord_ok and bool(acc) and all(a.get("closes") for a in acc.values())
           and all(v["files_match_written"] for v in per.values())
           and fin.get("state") == "closed" and not fin.get("writer_alive") and not fin.get("compressor_alive")
           and not fin.get("failures") and not fin.get("dropped") and not fin.get("unwritten")
           and not fin.get("rejected_after_close") and fin.get("qsize") == 0 and fin.get("inflight") == 0
           and fin.get("pending") == 0 and fin.get("compress_backlog") == 0)
    G["G2_accounting"] = gate(ok2, streams=per, ordinals={"in_files": len(ords), "unique": len(set(ords)),
                                                          "lost": lost, "issued": issued, "closes": ord_ok},
                              records_with_wrong_binding=dict(bad_binding),
                              final={k: fin.get(k) for k in ("state", "writer_alive", "compressor_alive", "failures",
                                                             "dropped", "unwritten", "rejected_after_close", "qsize",
                                                             "inflight", "pending", "compress_backlog")})

    # ---- G3 producer pins and configuration
    sums = {}
    if (HERE / "SHA256SUMS").exists():
        for line in (HERE / "SHA256SUMS").read_text().splitlines():
            h, n = line.split(maxsplit=1)
            sums[n.lstrip("*")] = h
    pins_ok = all(smf.get("sources_sha256", {}).get(n) == sums.get(n) for n in V4_SOURCES)
    legacy = _legacy_rows(ld, smf.get("legacy_session"))
    start_row = next((r for r in legacy if r.get("ev") == "session_start"), None)
    largs = (start_row or {}).get("args") or {}
    cfg = {k: args.get(k) for k in CFG_KEYS}
    cfg_ok = start_row is not None and all(largs.get(k) == args.get(k) for k in CFG_KEYS) \
        and all(v is not None for v in cfg.values())
    G["G3_pins_config"] = gate(pins_ok and cfg_ok and args.get("also_m5") is False and args.get("span_min") == 15,
                               sources=smf.get("sources_sha256"), package_sums={n: sums.get(n) for n in V4_SOURCES},
                               also_m5=args.get("also_m5"), span_min=args.get("span_min"), projection_config=cfg,
                               legacy_and_raw_config_agree=cfg_ok, reference_feed=smf.get("reference_feed"))

    # ---- G4 legacy compatibility: actual legacy rows == projection from raw
    v3 = _load("ref_v3", HERE / "reference_v3" / "recorder_v3_proposed.py")
    v4 = _load("cur_v4", HERE / "recorder_v4_proposed.py")
    starts = {r["feed"]: r for r in legacy if r.get("ev") == "feed_start"}
    actual_pm = defaultdict(list)
    for r in legacy:
        if r.get("src") in PM_SRCS:
            actual_pm[r.get("cid")].append(r)
    parse_err = defaultdict(list)
    for r in legacy:
        if r.get("ev") == "parse_error":
            parse_err[r.get("feed")].append(r)
    feeds4, ok4 = {}, cfg_ok
    pm_feeds = sorted({e["f"] for e in streams["pm"]})
    covered_cids = set()
    for feed in pm_feeds:
        fs = starts.get(feed)
        if fs is None:
            feeds4[feed], ok4 = {"error": "no feed_start in legacy log"}, False
            continue
        mkt = {"condition_id": fs["cid"], "slug": fs["slug"], "window_ts": fs["window_ts"], "span_min": fs["span"],
               "end_ts": fs["end_ts"], "up_token": fs["tokens_up_dn"][0], "dn_token": fs["tokens_up_dn"][1]}
        covered_cids.add(fs["cid"])
        msgs = [(raw_capture.decode_payload(e), e["t"], e["m"]) for e in streams["pm"] if e["f"] == feed and e["k"] == "msg"]
        actual = actual_pm.get(fs["cid"], []) + parse_err.get(feed, [])
        kas = [r for r in actual if r.get("src") == "PM_BOOK" and r.get("k") == 1]
        st3, st4 = Counter(), Counter()
        p3 = rr.legacy_projection(v3, feed, mkt, msgs, kas, cfg["pm_throttle_ms"] or 0.0, cfg["depth_n"] or 15,
                                  actual=actual, stats=st3)
        p4 = rr.legacy_projection(v4, feed, mkt, msgs, kas, cfg["pm_throttle_ms"] or 0.0, cfg["depth_n"] or 15,
                                  actual=actual, stats=st4)
        same = rr.compare_rows(p3, p4)["equal"] and st3 == st4
        cmp = rr.compare_rows(p4, actual)
        unplaceable = st3["keepalive_unplaceable"] + st4["keepalive_unplaceable"]
        feeds4[feed] = {"messages": len(msgs), "keepalives_injected": len(kas), "keepalive_placement": dict(st4),
                        "keepalive_unplaceable_v3_v4": [st3["keepalive_unplaceable"], st4["keepalive_unplaceable"]],
                        "v3_equals_v4": same, **cmp}
        ok4 &= same and cmp["equal"] and unplaceable == 0     # QMS #102r1 P1: an unplaceable keepalive fails G4
    orphan_cids = sorted(c for c in actual_pm if c not in covered_cids)
    for f in ("BIN", "CB"):
        msgs = [(raw_capture.decode_payload(e), e["t"], e["m"]) for e in streams["spot"] if e["f"] == f and e["k"] == "msg"]
        actual = [r for r in legacy if r.get("src") == f] + parse_err.get(f, [])
        p3 = rr.spot_projection(v3, f, msgs, cfg["spot_throttle_ms"] or 0.0)
        p4 = rr.spot_projection(v4, f, msgs, cfg["spot_throttle_ms"] or 0.0)
        same = rr.compare_rows(p3, p4)["equal"]
        cmp = rr.compare_rows(p4, actual)
        feeds4[f] = {"messages": len(msgs), "v3_equals_v4": same, **cmp}
        ok4 &= same and cmp["equal"] and len(msgs) > 0
    compared = set(PM_SRCS) | {"BIN", "CB"}
    excluded = Counter(r.get("ev") or r.get("src") for r in legacy
                       if r.get("src") not in compared and r.get("ev") != "parse_error")
    leaked = [r for r in legacy if r.get("feed") in ("BIN_TRADE", "POLYBOLT")
              or str(r.get("feed") or "").startswith("PMB:")]                 # revision 6: the pilot is raw-only
    ok4 &= bool(pm_feeds) and not orphan_cids and not leaked
    G["G4_legacy_compatibility"] = gate(ok4, feeds=feeds4, legacy_pm_rows_without_raw_feed=orphan_cids,
                                        raw_only_rows_in_legacy=len(leaked),
                                        excluded_lifecycle_rows=dict(excluded),
                                        exclusion_note="lifecycle rows (ev=...) are not projected; keepalive rows "
                                                       "are compared at the first admissible placement (wall time, "
                                                       "then before/inside one of the last 3 messages within 1 s) "
                                                       "that reproduces the recorded rows; placements away from "
                                                       "wall time are counted per feed")

    # ---- G5 book replay
    rep = rr.replay_session(sd, streams=streams)
    summ = rep.summary()
    ok5 = summ["books"] > 0 and summ["top_of_book_changes"] > 0
    G["G5_book_replay"] = gate(ok5, **{k: v for k, v in summ.items() if k != "stats"},
                               stats={k: v for k, v in summ["stats"].items() if not k.startswith("event_")},
                               event_types={k[6:]: v for k, v in summ["stats"].items() if k.startswith("event_")})
    if summ["exclusions"] or summ["loss_intervals"]:
        quals.append(f"G5: {summ['exclusions']} book intervals excluded under the declared rule "
                     f"({summ['exclusions_closed_by_snapshot']} closed by a snapshot, "
                     f"{summ['exclusions_ended_at_recorded_epoch_end']} at a recorded epoch end: "
                     f"{summ['excluded_seconds_observed']} s observed, max {summ['excluded_seconds_observed_max']} s; "
                     f"{summ['exclusions_censored']} censored, lower bound "
                     f"{summ['excluded_seconds_censored_lower_bound']} s); {summ['loss_intervals']} loss intervals applied")

    # ---- G6 feeds, drop test, reference
    by_feed = defaultdict(list)
    for s in ("pm", "spot", "ref", "pmb"):
        for e in streams[s]:
            by_feed[e["f"]].append(e)
    ref_enabled = smf.get("reference_feed") == "enabled"
    pmb_feeds = sorted({e["f"] for e in streams["pmb"]})                 # revision 6 pilot
    if args.get("pm_backup"):
        pmb_feeds = sorted(set(pmb_feeds) | {"PMB:" + f.split(":", 1)[1] for f in pm_feeds})
    expected = pm_feeds + pmb_feeds + ["BIN", "CB"] + (["BIN_TRADE"] if args.get("binance_trades") else []) \
        + (["POLYBOLT"] if ref_enabled else [])
    present = {f: sum(e["k"] == "open" for e in by_feed[f]) >= 1 and sum(e["k"] == "msg" for e in by_feed[f]) >= 1
               for f in expected}

    def recovered(f: str, envs: list[dict], after_t: float, epoch_before: int) -> bool:
        new = [e for e in envs if e["e"] > epoch_before and e["t"] >= after_t and e["k"] == "msg"]
        if f.startswith("PM:") or f.startswith("PMB:"):
            return any(isinstance(d, (dict, list)) and any(isinstance(x, dict) and x.get("event_type") == "book"
                                                          for x in (d if isinstance(d, list) else [d]))
                       for d in (_payload_json(e) for e in new))
        if f == "POLYBOLT":
            chans = {(_payload_json(e) or {}).get("channel") for e in new}
            return all(c in chans for c in REF_CHANNELS)
        return bool(new)
    drop = None
    drop_rows = [r for r in legacy if r.get("ev") == "drop_test_fire"]
    if expect_drop:
        if not drop_rows:
            drop = {"error": "no drop_test_fire row in the legacy log", "ok": False}
        else:
            td = drop_rows[0]["t"]
            per_feed = {}
            for f in expected:
                envs = by_feed[f]
                if not envs or not (envs[0]["t"] < td < envs[-1]["t"]):
                    continue                                   # not active at the drop
                ep = max(e["e"] for e in envs if e["t"] <= td)
                per_feed[f] = {"epoch_at_drop": ep, "new_epoch_open": any(e["k"] == "open" and e["e"] > ep for e in envs),
                               "recovered": recovered(f, envs, td, ep)}
            drop = {"t": td, "feeds_active": per_feed,
                    "ok": bool(per_feed) and all(v["new_epoch_open"] and v["recovered"] for v in per_feed.values())}
    plan = []                                                         # revision 6: --drop-plan fires
    for ce in streams["ctrl"]:
        c = (_payload_json(ce) or {}) if ce["k"] == "status" else {}
        if c.get("event") != "drop_plan_fire":
            continue
        fire_t = ce["t"]
        per_feed = {}
        for f in c.get("feeds") or []:
            envs = by_feed[f]
            before = [e["e"] for e in envs if fire_t is not None and e["t"] <= fire_t]
            ep = (c.get("epochs_before") or {}).get(f)                # recorded before forcing (revision 6)
            ep = ep if ep is not None else (max(before) if before else 0)
            per_feed[f] = {"epoch_at_drop": ep, "new_epoch_open": any(e["k"] == "open" and e["e"] > ep for e in envs),
                           "recovered": recovered(f, envs, fire_t or 0.0, ep)}
        plan.append({"target": c.get("target"), "at_s": c.get("at_s"), "feeds": per_feed,
                     "ok": bool(per_feed) and all(v["new_epoch_open"] and v["recovered"] for v in per_feed.values())})
    ping_s = float(args.get("pm_text_ping_s") or 0.0)
    heartbeat, reconnects = {}, {}
    for f in pm_feeds + pmb_feeds:
        envs = by_feed[f]
        opens = sorted((e["e"], e["t"]) for e in envs if e["k"] == "open")
        open_m = {e["e"]: e["m"] for e in envs if e["k"] == "open"}
        rows = []
        for i, (ep, t_open) in enumerate(opens):            # revision 6b (QMS #104 P6): cadence, not counts
            ends = [e["m"] for e in envs if e["e"] == ep and e["k"] in ("close", "reconnect_plan")]
            nxt = open_m.get(opens[i + 1][0]) if i + 1 < len(opens) else None
            censored = not ends and nxt is None
            end_m = min(ends) if ends else (nxt if nxt is not None else max(e["m"] for e in envs))
            pings = [e for e in envs if e["e"] == ep and e["k"] == "ping"]
            pongs = sum(1 for e in envs if e["e"] == ep and e["k"] == "msg" and e["p"] == "PONG")
            text_ok = all((_payload_json(e) or {}).get("opcode") == "text" for e in pings)
            if ping_s:
                row = heartbeat_cadence(open_m[ep], end_m, [e["m"] for e in pings], pongs, text_ok, ping_s, censored)
            else:
                row = {"seconds": round((end_m - open_m[ep]) / 1e9, 3), "ok": True, "note": "heartbeat not enabled"}
            rows.append({"epoch": ep, **row})
        heartbeat[f] = rows
        plans = [{**(_payload_json(e) or {}), "t": e["t"], "e": e["e"]} for e in envs if e["k"] == "reconnect_plan"]
        rc = []
        for pl in plans:
            nxt = next((t for ep, t in opens if ep == pl["e"] + 1), None)
            fb = next((e["t"] for e in envs if e["e"] == pl["e"] + 1 and e["k"] == "msg"
                       and isinstance(_payload_json(e), (dict, list))
                       and any(isinstance(x, dict) and x.get("event_type") == "book"
                               for x in (_payload_json(e) if isinstance(_payload_json(e), list) else [_payload_json(e)]))),
                      None)
            rc.append({"from_epoch": pl["e"], "step": pl.get("step"), "planned_delay_s": pl.get("delay_s"),
                       "healthy_s": pl.get("healthy_s"), "last_close": pl.get("last_close"),
                       "plan_to_open_s": None if nxt is None else round(nxt - pl["t"], 3),
                       "plan_to_first_book_s": None if fb is None else round(fb - pl["t"], 3)})
        reconnects[f] = rc
    hb_ok = all(r["ok"] for rows in heartbeat.values() for r in rows)
    pm_epochs = {}
    for f in pm_feeds + pmb_feeds:
        with_msgs = sorted({e["e"] for e in by_feed[f] if e["k"] == "msg"})
        no_book = [ep for ep in with_msgs if not recovered(f, [e for e in by_feed[f] if e["e"] == ep], -1e18, ep - 1)]
        policy = Counter(str((_payload_json(e) or {}).get("where")) for e in by_feed[f] if e["k"] == "error"
                         and (_payload_json(e) or {}).get("where") in RECEIVE_POLICY_EVENTS)
        pm_epochs[f] = {"epochs": sorted({e["e"] for e in by_feed[f]}), "epochs_with_messages": with_msgs,
                        "epochs_without_book_snapshot": no_book, "every_epoch_has_book": not no_book,
                        "receive_policy_events": dict(policy)}
        if policy:                                  # revision 6b (QMS #104 ruling 3): the recorded qualification
            quals.append(f"G6: {f} receive-policy events {dict(policy)} (invalid TEXT is stored as bytes, its "
                         f"epoch's books are excluded until the next snapshot, and the connection is reconnected)")
    ctrl = [_payload_json(e) or {} for e in streams["ctrl"] if e["k"] == "status"]
    ref = None
    if ref_enabled:
        # Revision 4: qualified on the RAW frames over the whole session -- exact source on every frame (live points
        # and snapshot batches), a `subscribed` acknowledgement in every epoch that carries frames, no frame gap
        # (from the feed's first open to the session stop, across reconnects) above the stale limit, and no period
        # in which the feed was unavailable.
        stale_s = float(args.get("ref_stale_s") or 60.0)
        want = str(args.get("ref_expected_source") or "chainlink").lower()
        stop_t = smf.get("stopped_wall") or (streams["ctrl"][-1]["t"] if streams["ctrl"] else 0)
        envs = by_feed["POLYBOLT"]
        opens = [e["t"] for e in envs if e["k"] == "open"]
        chans = {c: {"frames": 0, "snapshots": 0, "sources": Counter(), "bad_source": 0, "times": [],
                     "epochs_with_frames": set(), "epochs_acked": set()} for c in REF_CHANNELS}
        for e in envs:
            if e["k"] != "msg":
                continue
            d = _payload_json(e)
            if not isinstance(d, dict):
                continue
            if d.get("op") == "subscribed" and d.get("channel") in chans:
                chans[d["channel"]]["epochs_acked"].add(e["e"])
                continue
            if d.get("op") is not None or d.get("channel") not in chans:
                continue
            c = chans[d["channel"]]
            c["frames"] += 1
            c["snapshots"] += bool(d.get("snapshot"))
            c["times"].append(e["t"])
            c["epochs_with_frames"].add(e["e"])
            pl = d.get("payload")
            src = pl.get("source") if isinstance(pl, dict) else None
            c["sources"][str(src)] += 1
            if not (isinstance(src, str) and src.lower() == want):
                c["bad_source"] += 1
        unavailable = [c for c in ctrl if c.get("event") == "reference_feed_unavailable"]
        out = {}
        for name, c in chans.items():
            pts = ([opens[0]] if opens else []) + sorted(c["times"]) + [stop_t]
            gap = max((b2 - a2 for a2, b2 in zip(pts, pts[1:])), default=None)
            unacked = sorted(c["epochs_with_frames"] - c["epochs_acked"])
            out[name] = {"frames": c["frames"], "snapshots": c["snapshots"], "sources": dict(c["sources"]),
                         "bad_source": c["bad_source"], "max_gap_s_incl_start_and_stop": None if gap is None else round(gap, 3),
                         "epochs_with_frames_but_no_ack": unacked,
                         "ok": (c["frames"] - c["snapshots"] > 0 and c["bad_source"] == 0 and gap is not None
                                and gap <= stale_s and not unacked)}
        ref = {"channels": out, "expected_source": want, "stale_limit_s": stale_s,
               "unavailable_events": len(unavailable), "unavailable_reasons": [u.get("reason") for u in unavailable]}
        ref["ok"] = bool(opens) and all(v["ok"] for v in out.values()) and not unavailable
    else:
        disabled = any(c.get("event") == "reference_feed_disabled" for c in ctrl)
        ref = {"disabled_record": disabled, "ok": disabled if profile == "public" else False}
        quals.append("reference prices: feed disabled in this capture; reference-dependent qualification absent")
    ok6 = all(present.values()) and (drop is None or drop["ok"]) and ref["ok"] \
        and all(v["every_epoch_has_book"] for v in pm_epochs.values()) and hb_ok and all(p["ok"] for p in plan)
    if profile == "reference" and not ref_enabled:
        ok6 = False
    G["G6_feeds"] = gate(ok6, expected=expected, present=present, pm_epochs=pm_epochs, drop_test=drop, reference=ref,
                         drop_plan=plan, text_heartbeat={"cadence_s": ping_s, "ok": hb_ok, "epochs": heartbeat},
                         pm_reconnects=reconnects)

    # ---- G7 metadata coverage by content
    refresh_s = float(args.get("meta_refresh_s") or 60.0)
    stop_wall = smf.get("stopped_wall") or (streams["ctrl"][-1]["t"] if streams["ctrl"] else 0)
    obs = defaultdict(list)                          # cid -> [(t, source, reason, content_ok)]
    itode_seen = defaultdict(set)
    meta_sources = ("gamma", "clob") + (("clob_markets",) if args.get("meta_clob_market_info") else ())
    for e in streams["meta"]:
        o = _payload_json(e) or {}
        cid = o.get("cid")
        try:
            b = json.loads(o.get("body") or "null")
        except (ValueError, TypeError):
            b = None
        good = False
        if o.get("status") == 200 and isinstance(b, dict) and cid:
            if o.get("source") == "gamma":
                ids = b.get("clobTokenIds")
                ids = json.loads(ids) if isinstance(ids, str) else ids
                toks = sorted(starts_by_cid_tokens(starts, cid))
                good = (str(b.get("conditionId")).lower() == cid.lower() and sorted(map(str, ids or [])) == toks
                        and all(b.get(k) is not None for k in ("orderPriceMinTickSize", "orderMinSize",
                                                               "feeSchedule", "description", "resolutionSource")))
            elif o.get("source") == "clob":
                good = (str(b.get("condition_id")).lower() == cid.lower()
                        and sorted(str(t.get("token_id")) for t in b.get("tokens") or [])
                        == sorted(starts_by_cid_tokens(starts, cid)) and b.get("minimum_tick_size") is not None)
            elif o.get("source") == "clob_markets":                   # revision 6 (M1): identity only; fields as-is
                good = (str(b.get("c")).lower() == cid.lower()
                        and sorted(str(t.get("t")) for t in b.get("t") or [] if isinstance(t, dict))
                        == sorted(starts_by_cid_tokens(starts, cid)))
                if good:
                    itode_seen[cid].add(repr(b.get("itode", "<absent>")))
        obs[cid].append((e["t"], o.get("source"), o.get("reason"), good))
    reaped = {r.get("cid"): r["t"] for r in legacy if r.get("ev") == "window_reap"}
    meta_ev, ok7 = {}, bool(pm_feeds)
    for feed in pm_feeds:
        fs = starts.get(feed)
        if fs is None:
            ok7 = False
            continue
        cid = fs["cid"]
        good = [(t, src, why) for t, src, why, g in obs.get(cid, []) if g]
        missing = []

        def has(reason: str, after: float = -1e18) -> bool:
            return all(any(src == s and why == reason and t >= after for t, src, why in good) for s in meta_sources)
        if not has("feed_start"):
            missing.append("feed_start")
        for e in by_feed[feed]:
            if e["k"] == "open" and e["e"] > 1 and not has("reconnect", e["t"]):
                missing.append(f"reconnect epoch {e['e']}")
        if cid in reaped and not has("window_end"):
            missing.append("window_end")
        lo, hi = max(fs["window_ts"], fs["t"]), min(fs["end_ts"], stop_wall)
        for s in meta_sources:
            ts = sorted(t for t, src, _ in good if src == s)
            if hi > lo + 2 * refresh_s:
                pts = [lo] + [t for t in ts if lo <= t <= hi] + [hi]
                gap = max(b - a for a, b in zip(pts, pts[1:]))
                if gap > 2 * refresh_s + 30:
                    missing.append(f"{s} refresh gap {round(gap, 1)} s")
        meta_ev[feed] = {"good_observations": Counter(f"{src}|{why}" for _, src, why in good), "missing": missing}
        ok7 &= not missing
    reg_path = sd.parent / "market_registry.json"                      # revision 6 (T1)
    registry = {"path": reg_path.name, "present": reg_path.exists(), "missing": []}
    if reg_path.exists():
        reg = json.loads(reg_path.read_text(encoding="utf-8"))
        for feed in pm_feeds:
            fs = starts.get(feed) or {}
            m = reg.get("markets", {}).get(fs.get("cid"))
            if m is None:
                registry["missing"].append(f"{feed}: not registered")
                continue
            if not any(c.get("session") == session for c in m.get("captures", [])):
                registry["missing"].append(f"{feed}: no capture span of this session")
            if sorted(a.get("token_id") for a in m.get("assets", [])) != sorted(fs.get("tokens_up_dn") or []):
                registry["missing"].append(f"{feed}: assets differ")
            if (m.get("backfill") or {}).get("chain_trades") not in ("pending", "completed", "unsupported", "failed"):
                registry["missing"].append(f"{feed}: no chain backfill status")
        registry["markets"] = len(reg.get("markets", {}))
        registry["absent_windows"] = sorted(reg.get("absent_windows", {}))
    else:
        registry["missing"].append("market_registry.json not found next to the session")
    registry_required = "book_poll_s" in args                          # revision-6 captures only
    ok7 &= (not registry_required) or not registry["missing"]
    G["G7_metadata_coverage"] = gate(ok7, refresh_s=refresh_s, sources=list(meta_sources),
                                     feeds={k: {**v, "good_observations": dict(v["good_observations"])}
                                            for k, v in meta_ev.items()},
                                     itode_values={k: sorted(v) for k, v in itode_seen.items()},
                                     registry=registry if registry_required else "not a revision-6 capture")

    # ---- G8 outcomes
    verdicts = [_payload_json(e) or {} for e in streams["outcome"] if e["k"] == "status"]
    ledger_path = sd.parent / "outcome_ledger.json"
    ledger = json.loads(ledger_path.read_text(encoding="utf-8"))["markets"] if ledger_path.exists() else {}
    due, ev8, bad8, pend8 = 0, {}, 0, 0
    for feed, fs in starts.items():
        if feed not in pm_feeds or fs["end_ts"] + min_age_outcome_s > stop_wall:
            continue
        due += 1
        cid = fs["cid"]
        finals = [v for v in verdicts if v.get("cid") == cid and v.get("state") == "final"]
        bound = bool(finals) and all((v.get("sources") or {}).get("chain", {}).get("block_hash") for v in finals)
        if finals and bound:
            st = "final"
        elif cid in ledger:
            st = f"accounted_{ledger[cid].get('phase')}_{ledger[cid].get('last_state') or 'unpolled'}"
            pend8 += 1
        else:
            st = "unaccounted" if not finals else "final_without_block_binding"
            bad8 += 1
        ev8[feed] = {"status": st, "states_seen": [v.get("state") for v in verdicts if v.get("cid") == cid]}
    res8 = False if bad8 else (None if (pend8 or not due) else True)
    G["G8_outcomes"] = gate(res8, markets_due=due, pending_accounted=pend8, markets=ev8,
                            meaning="PASS = every due market final with block-bound chain evidence; NA = none due "
                                    "or some still pending in the ledger (not proven)")
    if res8 is None:
        quals.append(f"G8: outcome not demonstrated ({due} markets due, {pend8} pending in the ledger)")

    # ---- G9 secrets (in-process; counts and paths only)
    vals = [v for v in (os.environ.get("POLY_API_KEY"), os.environ.get("POLY_API_SECRET"),
                        os.environ.get("POLY_API_PASSPHRASE")) if v] if g9_values is None else list(g9_values)
    hits = []
    if vals:
        forms = _secret_forms(vals)
        files9 = [p for p in sd.parent.rglob("*") if p.is_file()] + [p for p in ld.rglob("*") if p.is_file()]
        if stdout_file:
            files9.append(Path(stdout_file))
        for p in files9:
            data = p.read_bytes()
            if p.name.endswith(".gz"):
                try:
                    data = gzip.decompress(data)
                except OSError:
                    pass
            text = data.decode("utf-8", "replace")
            hit = any(f in text for f in forms)
            # Revision 4 (QMS #102 C1): decode every JSON document and every raw envelope payload (text or base64)
            # and look for the plain value in every decoded string, so no escaping (partial or full) hides it.
            docs = []
            try:
                docs.append(json.loads(text))
            except ValueError:
                for line in text.splitlines():
                    try:
                        docs.append(json.loads(line))
                    except ValueError:
                        continue
            for doc in docs:
                if hit:
                    break
                hit = _holds_any(doc, vals)
                if not hit and isinstance(doc, dict) and doc.get("v") == raw_capture.ENVELOPE_VERSION and "pt" in doc:
                    try:
                        pl = raw_capture.decode_payload(doc)
                        pl = pl.decode("utf-8", "replace") if isinstance(pl, bytes) else pl
                        hit = any(f in pl for f in forms)
                        if not hit:
                            hit = _holds_any(json.loads(pl), vals)
                    except (ValueError, TypeError):
                        pass
            if hit:
                hits.append(str(p))
    G["G9_secrets"] = gate((not hits) if vals else None, values_checked=len(vals), files_with_hits=hits)
    if not vals:
        quals.append("G9: untested (no credential values in this process)")

    # ---- G10 REST/WS sampled state agreement (revision 6)
    g10_on = float(args.get("book_poll_s") or 0.0) > 0
    if g10_on:
        v10 = book_verify.verify(sd, stop_wall=smf.get("stopped_wall"), streams=streams)
        v10.pop("per_poll", None)
        G["G10_rest_ws_agreement"] = gate(v10.pop("result"), **v10)
        if G["G10_rest_ws_agreement"]["result"] == "NA":
            quals.append(f"G10: not proven ({v10['full_windows']} fully captured windows, minimum "
                         f"{v10['min_full_windows']}; shortfalls {v10['coverage_shortfalls'][:4]})")
    else:
        G["G10_rest_ws_agreement"] = gate(None, note="REST verifier not enabled in this capture")
    mandatory = ["G1_integrity", "G2_accounting", "G3_pins_config", "G4_legacy_compatibility", "G5_book_replay",
                 "G6_feeds", "G7_metadata_coverage", "G8_outcomes"] + (["G9_secrets"] if profile == "reference" else []) \
        + (["G10_rest_ws_agreement"] if g10_on else [])
    if any(g["result"] == "FAIL" for g in G.values()):
        overall = "FAIL"
    elif any(G[k]["result"] == "NA" for k in mandatory):
        overall = "INCOMPLETE"
    else:
        overall = "PASS"
    return {"session_dir": str(sd), "build": build, "profile": profile, "overall": overall,
            "mandatory": mandatory, "not_proven": [k for k in mandatory if G[k]["result"] == "NA"],
            "qualifications": quals, "gates": G}


def starts_by_cid_tokens(starts: dict, cid: str) -> list[str]:
    for fs in starts.values():
        if fs.get("cid") == cid:
            return [str(t) for t in fs["tokens_up_dn"]]
    return []


def main(argv: list[str]) -> int:
    opts = {"--stdout": None, "--min-age-for-outcome-s": "1800", "--profile": "public", "--g9-env-file": None}
    pos, i = [], 0
    while i < len(argv):
        if argv[i] in opts:
            opts[argv[i]] = argv[i + 1]
            i += 2
        elif argv[i].startswith("--"):
            i += 1
        else:
            pos.append(argv[i])
            i += 1
    if opts["--profile"] not in ("public", "reference"):
        raise SystemExit("--profile must be public or reference")
    g9 = None
    if opts["--g9-env-file"]:
        kv = dict(line.split("=", 1) for line in Path(opts["--g9-env-file"]).read_text(encoding="utf-8").splitlines()
                  if "=" in line)
        g9 = [kv[k].strip() for k in ("POLY_API_KEY", "POLY_API_SECRET", "POLY_API_PASSPHRASE") if kv.get(k, "").strip()]
        if len(g9) != 3:
            raise SystemExit("--g9-env-file must hold POLY_API_KEY, POLY_API_SECRET and POLY_API_PASSPHRASE")
    res = analyse(pos[0], pos[1], opts["--stdout"], "--expect-drop-test" in argv,
                  float(opts["--min-age-for-outcome-s"]), opts["--profile"], g9_values=g9)
    print(json.dumps(res, indent=1, default=str))
    return {"PASS": 0, "FAIL": 1}.get(res["overall"], 2)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
