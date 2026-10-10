"""ref_meta_outcome.py -- recorder v4 side streams (SPEC_V4.md): market metadata, the pending-outcome ledger, and
small HTTP / chain helpers.  Raw observations go to the RawSink (`meta`, `outcome` streams); interpretation is
an explicit status record next to the evidence.

Repaired after QMS #100:
  B4  sources are reconciled by token identity, never by array position; the CTF payout vector and the
      slot -> token mapping are read at ONE finalized block (number, hash, chain id recorded), bound by block hash
      across provider fallback; without that evidence the state is never `final`.
  B5  a market is registered durably when it is first captured; terminal evidence sits in a durable outbox in the
      state file and is retired only after the sink confirms every record durable (dropped records are
      republished); after the fast-poll budget, entries are deferred (slow polling), never forgotten; a corrupt
      state file is set aside and reported, not silently replaced by an empty ledger.
  HTTP error bodies are kept.

Revision 3 (QMS #101 R2): an outbox acknowledgement is bound to the raw SESSION identity as well as the ordinal
(ordinals restart at 1 in every session).  After a restart into a different session every retained record is
republished in the new session, carrying the same stable `evidence_id`, and the entry retires only when those
exact records are durable in the session that acknowledged them.

Revision 6 (QMS #103 M1, T1):
  M1  the public /clob-markets/{condition_id} body joins the Gamma and CLOB observations at every metadata trigger
      (feed start, refresh, reconnect, window end): tick / minimum size, the full fee configuration, the taker-delay
      flag `itode`, the protocol version and any other returned trading constraint are kept verbatim.  Nothing is
      defaulted: a missing field is unknown, not zero/false.
  T1  MarketRegistry: the durable market/asset population of a raw namespace (condition, slug, both outcome ids and
      their venue labels, nominal window, every capture span, observed metadata versions, protocol / settlement
      family and an explicit chain-backfill status), including incomplete windows and windows that discovery
      never found.  The outcome ledger stays the outcome authority; the registry is the population authority.

Standard library only (the v3 deployment constraint)."""
from __future__ import annotations

import hashlib
import json
import os
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Callable, Optional

GAMMA_MARKET_BY_SLUG = "https://gamma-api.polymarket.com/markets/slug/{slug}"
CLOB_MARKET = "https://clob.polymarket.com/markets/{cid}"
CLOB_MARKET_INFO = "https://clob.polymarket.com/clob-markets/{cid}"      # revision 6 (M1): itode, fees, tick, size
CTF = "0x4d97dcd97ec945f40cf65f87097ace5ea0476045"
USDCE = "0x2791bca1f2de4661ed88a30c99a7a9449aa84174"
POLYGON_CHAIN_ID = 137
SEL_PAYOUT_DENOMINATOR = "0xdd34de67"          # keccak("payoutDenominator(bytes32)")[:4]
SEL_PAYOUT_NUMERATORS = "0x0504c814"           # keccak("payoutNumerators(bytes32,uint256)")[:4]
SEL_GET_COLLECTION_ID = "0x856296f7"           # keccak("getCollectionId(bytes32,bytes32,uint256)")[:4]
SEL_GET_POSITION_ID = "0x39dd7530"             # keccak("getPositionId(address,bytes32)")[:4]
RPCS = ["https://polygon.gateway.tenderly.co", "https://polygon.drpc.org", "https://polygon-bor-rpc.publicnode.com"]
TERMINAL = ("final", "conflict", "split_payout", "identity_mismatch")


def http_get(url: str, timeout: float = 20.0) -> dict:
    """One GET; returns the observation (never raises): request/response times, status, exact body text,
    including the body of an HTTP error."""
    obs: dict[str, Any] = {"method": "GET", "url": url, "t_req": time.time()}
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "recorder-v4"})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            obs["status"] = r.status
            obs["body"] = r.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as e:
        obs["status"] = e.code
        try:
            obs["body"] = e.read().decode("utf-8", "replace")
        except Exception:  # noqa: BLE001
            pass
        obs["error"] = f"HTTPError {e.code}"
    except Exception as e:  # noqa: BLE001
        obs["status"] = None
        obs["error"] = type(e).__name__ + ": " + str(e)[:200]
    obs["t_resp"] = time.time()
    return obs


def _rpc(url: str, method: str, params: list, timeout: float = 20.0) -> dict:
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode()
    obs: dict[str, Any] = {"provider": url, "method": method, "params": params, "t_req": time.time()}
    try:
        req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json",
                                                              "User-Agent": "recorder-v4"})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            obs["body"] = r.read().decode("utf-8", "replace")
        res = json.loads(obs["body"])
        if "result" in res:
            obs["result"] = res["result"]
        else:
            obs["error"] = str(res.get("error"))[:300]
    except Exception as e:  # noqa: BLE001
        obs["error"] = type(e).__name__ + ": " + str(e)[:200]
    obs["t_resp"] = time.time()
    return obs


def _word(hexstr: str) -> int:
    return int(hexstr, 16)


def read_payout(cid: str, rpc: Callable[..., dict] = _rpc, providers: list[str] = RPCS) -> dict:
    """The CTF payout vector and the slot -> position-id mapping of `cid`, read at ONE finalized block.

    The first provider reporting chain id 137 and a finalized block fixes (number, hash); every call is made
    with EIP-1898 {"blockHash": hash}, so a fallback provider either answers for that same block or fails.
    Returns {"ok", "chain_id", "block_number", "block_hash", "denominator", "numerators", "slot_positions",
    "observations"}; ok=False when any piece is missing (then nothing is concluded)."""
    obs: list[dict] = []
    out: dict[str, Any] = {"ok": False, "observations": obs}
    block = None
    for p in providers:
        cid_o = rpc(p, "eth_chainId", [])
        obs.append(cid_o)
        if "result" not in cid_o or _word(cid_o["result"]) != POLYGON_CHAIN_ID:
            continue
        b = rpc(p, "eth_getBlockByNumber", ["finalized", False])
        obs.append({k: v for k, v in b.items() if k != "body"})
        if "result" in b and b["result"]:
            block = {"chain_id": POLYGON_CHAIN_ID, "block_number": _word(b["result"]["number"]),
                     "block_hash": b["result"]["hash"], "block_provider": p}
            break
    if block is None:
        return out
    out.update(block)
    at = {"blockHash": block["block_hash"]}

    def call(data: str) -> Optional[str]:
        for p in [block["block_provider"]] + [q for q in providers if q != block["block_provider"]]:
            o = rpc(p, "eth_call", [{"to": CTF, "data": data}, at])
            obs.append(o)
            if "result" in o:
                return o["result"]
        return None
    c = cid[2:] if cid.startswith("0x") else cid
    den = call(SEL_PAYOUT_DENOMINATOR + c)
    nums = [call(SEL_PAYOUT_NUMERATORS + c + f"{i:064x}") for i in (0, 1)]
    positions = []
    for index_set in (1, 2):                     # outcome slot i <-> index set 1 << i
        coll = call(SEL_GET_COLLECTION_ID + "00" * 32 + c + f"{index_set:064x}")
        pos = call(SEL_GET_POSITION_ID + "00" * 12 + USDCE[2:] + coll[2:]) if coll else None
        positions.append(str(_word(pos)) if pos else None)
    if den is None or any(n is None for n in nums) or any(p is None for p in positions):
        return out
    out.update({"ok": True, "denominator": _word(den), "numerators": [_word(n) for n in nums],
                "slot_positions": positions})
    return out


def interpret_outcome(cid: str, tokens_up_dn: list[str], gamma_body: Optional[str], clob_body: Optional[str],
                      chain: Optional[dict]) -> dict:
    """Pure: each source's winner as a TOKEN ID, then a state.  `final` needs a block-bound chain payout whose
    one-hot slot maps to one of the recorded tokens, and no answering source naming another token."""
    toks = [str(t) for t in tokens_up_dn]
    src: dict[str, dict] = {}
    # Gamma
    g = {"status": "unavailable"}
    try:
        m = json.loads(gamma_body) if gamma_body else None
        if isinstance(m, dict):
            ids = m.get("clobTokenIds")
            ids = json.loads(ids) if isinstance(ids, str) else ids
            prices = m.get("outcomePrices")
            prices = json.loads(prices) if isinstance(prices, str) else prices
            if str(m.get("conditionId", "")).lower() != cid.lower() or sorted(map(str, ids or [])) != sorted(toks):
                g = {"status": "identity_mismatch"}
            elif str(m.get("umaResolutionStatus")) != "resolved":
                g = {"status": "pending", "uma": m.get("umaResolutionStatus")}
            elif isinstance(prices, list) and len(prices) == len(ids) and sorted(prices) == ["0", "1"]:
                g = {"status": "resolved", "winner": str(ids[prices.index("1")])}
            else:
                g = {"status": "unrecognised", "outcomePrices": prices}
    except Exception as e:  # noqa: BLE001
        g = {"status": "unavailable", "error": type(e).__name__}
    src["gamma"] = g
    # CLOB
    c = {"status": "unavailable"}
    try:
        m = json.loads(clob_body) if clob_body else None
        if isinstance(m, dict):
            tk = m.get("tokens") or []
            if str(m.get("condition_id", "")).lower() != cid.lower() or sorted(str(t.get("token_id")) for t in tk) != sorted(toks):
                c = {"status": "identity_mismatch"}
            else:
                wins = [str(t["token_id"]) for t in tk if t.get("winner") is True]
                c = ({"status": "resolved", "winner": wins[0]} if len(wins) == 1
                     else {"status": "pending" if not m.get("closed") or not wins else "unrecognised"})
    except Exception as e:  # noqa: BLE001
        c = {"status": "unavailable", "error": type(e).__name__}
    src["clob"] = c
    # chain
    ch = {"status": "unavailable"}
    if chain and chain.get("ok"):
        bind = {k: chain.get(k) for k in ("chain_id", "block_number", "block_hash")}
        if sorted(chain["slot_positions"]) != sorted(toks):
            ch = {"status": "identity_mismatch", **bind}
        elif chain["denominator"] == 0:
            ch = {"status": "pending", **bind}
        else:
            nums, den = chain["numerators"], chain["denominator"]
            one_hot = [i for i, n in enumerate(nums) if n == den]
            if len(one_hot) == 1 and sum(nums) == den:
                ch = {"status": "resolved", "winner": chain["slot_positions"][one_hot[0]], **bind}
            else:
                ch = {"status": "split_payout", "numerators": nums, "denominator": den, **bind}
    src["chain"] = ch
    winners = {k: v["winner"] for k, v in src.items() if v["status"] == "resolved"}
    if any(v["status"] == "identity_mismatch" for v in src.values()):
        state = "identity_mismatch"
    elif len(set(winners.values())) > 1:
        state = "conflict"
    elif ch["status"] == "split_payout":
        state = "split_payout"
    elif ch["status"] == "resolved":
        state = "final"
    elif winners:
        state = "observed_unconfirmed"
    else:
        state = "pending"
    win = next(iter(winners.values()), None) if state in ("final", "observed_unconfirmed") else None
    return {"state": state, "sources": src, "winner_token": win,
            "winner_leg": (("UP" if win == toks[0] else "DN") if win else None)}


class MetadataCollector:
    """Raw market metadata: at feed start, on every reconnect, at window end and every `refresh_s` while the
    window is active (best-effort evidence in the meta stream)."""

    def __init__(self, put: Callable[..., Any], *, refresh_s: float = 60.0, min_gap_s: float = 0.5,
                 getter: Callable[[str], dict] = http_get, attempts: int = 3, retry_gap_s: float = 2.0,
                 on_observation: Optional[Callable[[dict, str, dict], None]] = None,
                 clob_market_info: bool = True) -> None:
        self.put, self.refresh_s, self.min_gap_s, self.get = put, refresh_s, min_gap_s, getter
        self.attempts, self.retry_gap_s = attempts, retry_gap_s
        self.on_observation, self.clob_market_info = on_observation, clob_market_info   # revision 6
        self._active: dict[str, dict] = {}
        self._due: list[tuple[str, str]] = []
        self._last_refresh: dict[str, float] = {}
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, name="meta", daemon=True)

    def start(self) -> None:
        self._thread.start()

    def market_started(self, mkt: dict) -> None:
        with self._lock:
            self._active[mkt["condition_id"]] = mkt
            self._due.append((mkt["condition_id"], "feed_start"))

    def reconnected(self, cid: str) -> None:
        with self._lock:
            if cid in self._active:
                self._due.append((cid, "reconnect"))

    def market_ended(self, cid: str) -> None:
        with self._lock:
            self._due.append((cid, "window_end"))

    def _fetch(self, mkt: dict, reason: str) -> None:
        sources = [("gamma", GAMMA_MARKET_BY_SLUG.format(slug=mkt["slug"])),
                   ("clob", CLOB_MARKET.format(cid=mkt["condition_id"]))]
        if self.clob_market_info:
            sources.append(("clob_markets", CLOB_MARKET_INFO.format(cid=mkt["condition_id"])))
        for name, url in sources:
            for attempt in range(1, self.attempts + 1):    # bounded retry; every attempt is kept as evidence
                if self._stop.is_set():
                    return
                obs = self.get(url)
                obs.update({"source": name, "reason": reason, "cid": mkt["condition_id"], "slug": mkt["slug"],
                            "attempt": attempt})
                self.put("meta", name, 0, "http", obs)
                if self.on_observation is not None:
                    try:
                        self.on_observation(mkt, name, obs)          # revision 6: registry metadata versions
                    except Exception as e:  # noqa: BLE001  (the registry must never stop metadata capture)
                        self.put("ctrl", "registry", 0, "status", {"event": "registry_error", "where": "metadata",
                                                                    "error": type(e).__name__ + ": " + str(e)[:200]})
                time.sleep(self.min_gap_s)
                if obs.get("status") == 200:
                    break
                self._stop.wait(self.retry_gap_s)

    def _loop(self) -> None:
        while not self._stop.is_set():
            now = time.time()
            with self._lock:
                due, self._due = self._due, []
                for cid, mkt in self._active.items():
                    if now - self._last_refresh.get(cid, now) >= self.refresh_s and now <= mkt["end_ts"]:
                        due.append((cid, "refresh"))
                actives = dict(self._active)
            for cid, reason in due:
                mkt = actives.get(cid)
                if mkt is None:
                    continue
                self._fetch(mkt, reason)
                self._last_refresh[cid] = time.time()
                if reason == "window_end":
                    with self._lock:
                        self._active.pop(cid, None)
            self._stop.wait(1.0)

    def stop(self, timeout: float = 30.0) -> bool:
        self._stop.set()
        self._thread.join(timeout=timeout)
        return not self._thread.is_alive()


class MarketRegistry:
    """Durable market/asset registry of one raw namespace (QMS #103 T1), state file `market_registry.json`:
    {"version": 1, "markets": {cid: {...}}, "absent_windows": {window_ts: {...}}}.
    Per market: condition_id, slug, question, window_ts, end_ts, span_min, assets [{token_id, leg, label}],
    first_registered_wall, captures [{session, feed, start_wall, end_wall, end_reason}], metadata_versions
    {source: {body_sha256: first_seen_wall}}, protocol_observations [{source, wall, body_sha256, fields}] (fields
    exactly as the venue returned them: version, neg_risk, itode, fee configuration, ...; one entry per new body),
    protocol (the view of each source's LATEST observation, with "as_of" times; revision 6b, QMS #104 T1/M1),
    backfill {"chain_trades": pending|completed|unsupported|failed}.
    Entries are never removed: incomplete and excluded windows stay visible.  A missing backfill job is reported as
    `pending`, never as zero trading.  Writes are atomic and durable (temp file, fsync, rename)."""

    BACKFILL_STATES = ("pending", "completed", "unsupported", "failed")

    def __init__(self, state_path: Path, session: str) -> None:
        self.path, self.session = Path(state_path), session
        self._lock = threading.Lock()
        self.recovery_failure: Optional[dict] = None
        self.state = self._load()

    def _load(self) -> dict:
        if not self.path.exists():
            return {"version": 1, "markets": {}, "absent_windows": {}}
        try:
            st = json.loads(self.path.read_text(encoding="utf-8"))
            if not isinstance(st, dict) or st.get("version") != 1 or not isinstance(st.get("markets"), dict):
                raise ValueError("unexpected registry layout")
            st.setdefault("absent_windows", {})
            return st
        except Exception as e:  # noqa: BLE001  (kept aside and reported, never silently replaced)
            aside = self.path.with_name(self.path.name + f".corrupt-{int(time.time())}")
            os.replace(self.path, aside)
            self.recovery_failure = {"event": "market_registry_corrupt", "error": type(e).__name__ + ": " + str(e)[:200],
                                     "kept_as": aside.name}
            return {"version": 1, "markets": {}, "absent_windows": {}}

    def _save(self) -> None:
        import raw_capture
        raw_capture.atomic_replace_json(self.path, self.state)

    def register(self, mkt: dict, feed: str) -> None:
        cid = mkt["condition_id"]
        now = time.time()
        with self._lock:
            m = self.state["markets"].get(cid)
            if m is None:
                m = self.state["markets"][cid] = {
                    "condition_id": cid, "slug": mkt["slug"], "question": mkt.get("question"),
                    "window_ts": mkt["window_ts"], "end_ts": mkt["end_ts"], "span_min": mkt.get("span_min"),
                    "assets": [{"token_id": str(mkt["up_token"]), "leg": "UP", "label": None},
                               {"token_id": str(mkt["dn_token"]), "leg": "DN", "label": None}],
                    "first_registered_wall": now, "captures": [], "metadata_versions": {}, "protocol": {},
                    "backfill": {"chain_trades": "pending"}}
            m["captures"].append({"session": self.session, "feed": feed, "start_wall": now, "end_wall": None,
                                  "end_reason": None})
            self.state["absent_windows"].pop(str(mkt["window_ts"]), None)
            self._save()

    def capture_ended(self, cid: str, reason: str, stats: Optional[dict] = None) -> None:
        now = time.time()
        with self._lock:
            m = self.state["markets"].get(cid)
            if m is None:
                return
            for c in reversed(m["captures"]):
                if c["session"] == self.session and c["end_wall"] is None:
                    c.update({"end_wall": now, "end_reason": reason, **({"stats": stats} if stats else {})})
                    break
            self._save()

    def close_session(self, reason: str = "session_stop") -> None:
        """Every capture span of this session still open ends now (shutdown before the reap)."""
        now = time.time()
        with self._lock:
            changed = False
            for m in self.state["markets"].values():
                for c in m["captures"]:
                    if c["session"] == self.session and c["end_wall"] is None:
                        c.update({"end_wall": now, "end_reason": reason})
                        changed = True
            if changed:
                self._save()

    def note_metadata(self, mkt: dict, source: str, obs: dict) -> None:
        """A content-bearing metadata observation: record its version (body hash) and, for clob_markets, the venue's
        outcome labels and protocol fields exactly as returned (absent fields stay absent)."""
        if obs.get("status") != 200 or not obs.get("body"):
            return
        cid = mkt["condition_id"]
        h = hashlib.sha256(obs["body"].encode("utf-8")).hexdigest()
        with self._lock:
            m = self.state["markets"].get(cid)
            if m is None:
                return
            vers = m["metadata_versions"].setdefault(source, {})
            # The version catalogue is deduplicated; the latest observation is not.
            vers.setdefault(h, obs.get("t_resp"))
            try:
                b = json.loads(obs["body"])
            except ValueError:
                b = None
            if source == "clob_markets" and isinstance(b, dict) and str(b.get("c", "")).lower() == cid.lower():
                labels = {str(t.get("t")): t.get("o") for t in b.get("t") or [] if isinstance(t, dict)}
                for a in m["assets"]:
                    if a["token_id"] in labels:
                        a["label"] = labels[a["token_id"]]
                fields = {k: b[k] for k in ("v", "itode", "fd", "mts", "mos", "nr", "ao", "aot") if k in b}
                fields["clob_markets_keys"] = sorted(b)
                self._observe_protocol(m, source, h, obs.get("t_resp"), fields)
            if source == "clob" and isinstance(b, dict) and str(b.get("condition_id", "")).lower() == cid.lower():
                self._observe_protocol(m, source, h, obs.get("t_resp"),
                                       {k: b[k] for k in ("neg_risk", "neg_risk_market_id") if k in b})
            self._save()

    @staticmethod
    def _observe_protocol(m: dict, source: str, body_sha256: str, wall: Any, fields: dict) -> None:
        """Revision 6b (QMS #104 T1/M1, #104r2 F1): protocol fields are dated observations, not immutable truths.
        `protocol_observations` is chronological, one run per consecutive identical body of a source: a repeat of
        that source's current body extends the run (last_wall, count); any other body -- including a return to an
        earlier version -- starts a new run.  The current view holds each source's LATEST run, with as_of = its last
        observation, so a field that a later body omits is unknown, never carried forward as if newly confirmed.
        (`metadata_versions` stays the deduplicated first-seen catalogue.)"""
        obs = m.setdefault("protocol_observations", [])
        last = next((o for o in reversed(obs) if o["source"] == source), None)
        if last is not None and last["body_sha256"] == body_sha256:
            last["last_wall"], last["count"] = wall, last.get("count", 1) + 1
        else:
            obs.append({"source": source, "wall": wall, "last_wall": wall, "count": 1, "body_sha256": body_sha256,
                        "fields": fields})
        latest = {}
        for o in obs:
            latest[o["source"]] = o
        view = {}
        for o in latest.values():
            view.update(o["fields"])
        view["as_of"] = {s: o.get("last_wall", o["wall"]) for s, o in latest.items()}
        m["protocol"] = view

    def absent_window(self, window_ts: int, span_min: int, detail: dict) -> None:
        """A nominal window that discovery never produced (visible absence, X2)."""
        with self._lock:
            if any(m["window_ts"] == window_ts for m in self.state["markets"].values()):
                return
            key = str(window_ts)
            if key not in self.state["absent_windows"]:
                self.state["absent_windows"][key] = {"window_ts": window_ts, "span_min": span_min,
                                                     "session": self.session, "noted_wall": time.time(), **detail}
                self._save()

    def set_backfill(self, cid: str, job: str, state: str, detail: Optional[dict] = None) -> None:
        if state not in self.BACKFILL_STATES:
            raise ValueError(f"backfill state must be one of {self.BACKFILL_STATES}")
        with self._lock:
            self.state["markets"][cid]["backfill"][job] = state
            if detail:
                self.state["markets"][cid].setdefault("backfill_detail", {})[job] = detail
            self._save()


def export_backfill(registry_path: Path, job: str = "chain_trades") -> list[dict]:
    """The backfill work list keyed to the registry: one row per registered market (a missing job is `pending`)."""
    st = json.loads(Path(registry_path).read_text(encoding="utf-8"))
    rows = []
    for cid, m in sorted(st["markets"].items(), key=lambda kv: kv[1]["window_ts"]):
        rows.append({"condition_id": cid, "slug": m["slug"], "window_ts": m["window_ts"], "end_ts": m["end_ts"],
                     "assets": m["assets"], "protocol_version": m["protocol"].get("v"),
                     "capture_spans": [(c["start_wall"], c["end_wall"]) for c in m["captures"]],
                     "backfill_state": m["backfill"].get(job, "pending")})
    return rows


def evidence_id(payload: dict) -> str:
    """Stable identity of one outcome evidence record (deduplicates republished copies across sessions)."""
    body = json.dumps({k: v for k, v in payload.items() if k != "evidence_id"}, sort_keys=True, default=str)
    return hashlib.sha256(body.encode("utf-8")).hexdigest()[:32]


class OutcomeLedger:
    """Durable pending-outcome ledger.  State file (version 3; version 2 files are read):
    {"version": 3, "markets": {cid: {slug, end_ts, tokens_up_dn, registered, polls, last_poll, phase, terminal,
                                     outbox: [{"payload", "evidence_id", "session", "ordinal", "accepted"}]}}}
    phase: waiting -> fast (poll every poll_s until end + fast_window_s) -> deferred (every defer_poll_s).
    A terminal verdict and its observations stay in the outbox until the sink reports every record durable IN
    THE SESSION THAT ACKNOWLEDGED IT; entries acknowledged by another (earlier) session are republished."""

    def __init__(self, sink: Any, state_path: Path, *, poll_s: float = 60.0, settle_s: float = 30.0,
                 fast_window_s: float = 6 * 3600, defer_poll_s: float = 1800.0,
                 getter: Callable[[str], dict] = http_get,
                 payout_reader: Callable[[str], dict] = read_payout) -> None:
        self.sink, self.state_path = sink, Path(state_path)
        self.poll_s, self.settle_s, self.fast_window_s, self.defer_poll_s = poll_s, settle_s, fast_window_s, defer_poll_s
        self.get, self.read_payout = getter, payout_reader
        self._lock = threading.Lock()
        self.recovery_failure: Optional[dict] = None
        self.markets: dict[str, dict] = self._load()
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, name="outcome", daemon=True)

    @property
    def pending(self) -> dict:
        return self.markets

    def _load(self) -> dict:
        if not self.state_path.exists():
            return {}
        try:
            st = json.loads(self.state_path.read_text(encoding="utf-8"))
            if not isinstance(st, dict) or st.get("version") not in (2, 3) or not isinstance(st.get("markets"), dict):
                raise ValueError("unexpected ledger state layout")
            return st["markets"]
        except Exception as e:  # noqa: BLE001  (explicit recovery failure; the file is kept, not overwritten)
            aside = self.state_path.with_name(self.state_path.name + f".corrupt-{int(time.time())}")
            os.replace(self.state_path, aside)
            self.recovery_failure = {"event": "outcome_state_corrupt", "error": type(e).__name__ + ": " + str(e)[:200],
                                     "kept_as": aside.name}
            return {}

    def _save(self) -> None:
        import raw_capture
        raw_capture.atomic_replace_json(self.state_path, {"version": 3, "markets": self.markets})

    def start(self) -> None:
        if self.recovery_failure is not None:
            self.sink.put("ctrl", "ledger", 0, "status", self.recovery_failure)
        self._thread.start()

    def register(self, mkt: dict) -> None:
        """Durable outcome interest, called when a market is first captured."""
        with self._lock:
            if mkt["condition_id"] in self.markets:
                return
            self.markets[mkt["condition_id"]] = {
                "slug": mkt["slug"], "end_ts": mkt["end_ts"], "tokens_up_dn": [str(mkt["up_token"]), str(mkt["dn_token"])],
                "registered": time.time(), "polls": 0, "last_poll": 0.0, "phase": "waiting", "terminal": None,
                "outbox": []}
            self._save()

    window_ended = register                       # idempotent; a reap after capture changes nothing

    def poll_one(self, cid: str, rec: dict) -> dict:
        g = self.get(GAMMA_MARKET_BY_SLUG.format(slug=rec["slug"]))
        c = self.get(CLOB_MARKET.format(cid=cid))
        chain = self.read_payout(cid)
        verdict = interpret_outcome(cid, rec["tokens_up_dn"], g.get("body"), c.get("body"), chain)
        verdict.update({"event": "outcome_verdict", "cid": cid, "slug": rec["slug"], "end_ts": rec["end_ts"],
                        "poll": rec["polls"] + 1, "age_s": round(time.time() - rec["end_ts"], 1)})
        observations = [{**g, "source": "gamma", "cid": cid}, {**c, "source": "clob", "cid": cid},
                        {**chain, "source": "ctf_payout", "cid": cid}]
        return {"verdict": verdict, "observations": observations}

    @property
    def session(self) -> Optional[str]:
        """The raw session that acknowledges ordinals now (None for a sink without a session identity)."""
        return getattr(self.sink, "session", None)

    def _publish(self, items: list[dict]) -> list[dict]:
        out = []
        for it in items:
            o, ok = self.sink.put_tracked("outcome", "ledger", 0, "status" if it.get("event") == "outcome_verdict" else "http", it)
            out.append({"payload": it, "evidence_id": it.get("evidence_id"), "session": self.session,
                        "ordinal": o, "accepted": ok})
        return out

    def _needs_republish(self, b: dict) -> bool:
        """R2: an acknowledgement from another session (or none, or a lost record) proves nothing here."""
        if not b.get("accepted") or b.get("ordinal") is None:
            return True
        if b.get("session") is None or b.get("session") != self.session:
            return True
        return bool(self._lost(b["ordinal"]))

    def _step(self, cid: str, now: float) -> None:
        with self._lock:
            rec = self.markets.get(cid)
            if rec is None:
                return
            rec = json.loads(json.dumps(rec))
        if rec["terminal"] is not None:                       # waiting for durable acknowledgement
            box = rec["outbox"]
            redo = [b for b in box if self._needs_republish(b)]
            if redo:
                fresh = self._publish([b["payload"] for b in redo])
                keep = [b for b in box if b not in redo] + fresh
                with self._lock:
                    self.markets[cid]["outbox"] = keep
                    self._save()
                return
            if all(b.get("session") == self.session and self.sink.is_durable(b["ordinal"]) for b in box):
                with self._lock:
                    del self.markets[cid]
                    self._save()
            return
        if now < rec["end_ts"] + self.settle_s:
            return
        interval = self.poll_s if now < rec["end_ts"] + self.fast_window_s else self.defer_poll_s
        if now - rec["last_poll"] < interval:
            return
        res = self.poll_one(cid, rec)
        v = res["verdict"]
        phase = "fast" if now < rec["end_ts"] + self.fast_window_s else "deferred"
        if v["state"] in TERMINAL:
            items = [{**p, "evidence_id": evidence_id(p)} for p in res["observations"] + [v]]
            with self._lock:                                 # durable outbox BEFORE publishing
                m = self.markets[cid]
                m.update({"polls": rec["polls"] + 1, "last_poll": time.time(), "phase": phase, "terminal": v,
                          "outbox": [{"payload": p, "evidence_id": p["evidence_id"], "session": None,
                                      "ordinal": None, "accepted": False} for p in items]})
                self._save()
            box = self._publish(items)
            with self._lock:
                self.markets[cid]["outbox"] = box
                self._save()
        else:
            self._publish(res["observations"] + [v])          # best-effort evidence; the market stays pending
            with self._lock:
                m = self.markets[cid]
                m.update({"polls": rec["polls"] + 1, "last_poll": time.time(), "phase": phase,
                          "last_state": v["state"]})
                self._save()

    def _lost(self, o: int) -> bool:
        return bool(self.sink.is_lost(o))

    def _loop(self) -> None:
        while not self._stop.is_set():
            now = time.time()
            with self._lock:
                cids = list(self.markets)
            for cid in cids:
                if self._stop.is_set():
                    break
                try:
                    self._step(cid, now)
                except Exception as e:  # noqa: BLE001
                    self.sink.put("ctrl", "ledger", 0, "status", {"event": "outcome_step_error", "cid": cid,
                                                                   "error": type(e).__name__ + ": " + str(e)[:200]})
            self._stop.wait(5.0)

    def stop(self, timeout: float = 30.0) -> bool:
        self._stop.set()
        self._thread.join(timeout=timeout)
        return not self._thread.is_alive()
