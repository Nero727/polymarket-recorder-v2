# Recorder v4 — build specification (design QMS #99, AGREE WITH CHANGES)

Status: revision 6 (2026-10-09): the data-completeness design approved with changes at QMS #103 and amended by
#103r1 (R1–R7 take precedence), built on revision 5b (QMS #102r1 P1, P2, D1, H1–H5), revision 4 (QMS #102 interim
C1–C3), revision 3 (QMS #101 R1–R7) and revision 2 (QMS #100 B1–B7); see "Revision 6" below. Awaiting the combined
package + handover review (QMS #104). Not deployed. The operator runs the on-box acceptance and the cutover.

## Purpose

Keep every received market update for study tasks 8–16, alongside market rules, outcomes and the resolution
price. The v3 outputs stay exactly as they are. "Unthrottled received L2 messages" is the claim. "Complete
exchange event history" is not.

## What changes and what does not

| Item | v3 | v4 |
|---|---|---|
| Legacy event log (`recorder_<session>_<day>.jsonl`): PM_BOOK at 100 ms, BIN/CB at 50 ms, PM_TRADE, lifecycle rows | as is | Existing measurement-row schemas and throttles are retained, with `schema_version` 3. The header contains additional v4 argument keys (accepted at QMS #100). Since revision 2 the raw-only feeds write their lifecycle rows to the raw ctrl stream, not to the legacy log. Equality applies to the tested book/trade projection on identical input, not to the entire live log. |
| Raw application payloads (PM market channel, Binance bookTicker, Coinbase ticker) | not kept | **every received message**, before parsing, filtering or throttling, in a separate v4 tree |
| PM subscription | `{"assets_ids", "type"}` | adds `"custom_feature_enabled": true` (best_bid_ask, new_market, market_resolved); the legacy handler ignores these types |
| Binance BTCUSDT trades (`btcusdt@trade`) | not captured | raw-only feed with venue trade time and trade ID |
| Reference prices (PolyBolt `price.crypto` btcusd, `price.crypto.twap` window 60 s) | not captured | Track configured, authenticated, subscription-accepted, live and unavailable states. Bound retries and timeouts across every handshake state, including subscribe-send/ack failure and repeated auth timeouts. Track fresh data separately for both expected channels within each connection epoch, resetting state on reconnect; traffic on one channel must not hide the other's staleness. Request the intended source where supported and validate it on actual data; an earlier successful source observation cannot qualify a later wrong source. Preserve snapshots and sequence/drop evidence. Without credentials emit an explicit disabled record and mark reference-dependent qualification absent. |
| Market metadata (Gamma `/markets/slug/{slug}`, CLOB `/markets/{condition_id}`) | slug lookup only | raw responses at feed start, on every reconnect, and every 60 s during the window |
| Outcomes | not captured | Register every captured market durably at feed start, poll after nominal close, and retain raw observations plus pending, terminal, conflicting and deferred state through restart. Reconcile by condition/token identity against verified settlement slots. Final requires a valid payout vector read at one identified finalized block on the supported chain/deployment, with raw block/response evidence and no explicit mapped-source conflict. An unavailable API is not agreement. Six hours limits fast polling only; unresolved cases remain for slower polling or explicit backfill. Do not retire the only recoverable terminal record until its evidence is durable; queue submission, including an ordinal returned on overflow, is insufficient. Corrupt state is an explicit recovery failure. |
| Clock status | session header only | every 10 min, plus wall/monotonic anchors |

## Raw envelope (`raw1`), one JSON line per record

`{"v":"raw1","b":build,"s":session,"st":stream,"f":feed,"e":epoch,"o":ordinal,"t":recv_wall,"m":recv_mono_ns,"k":kind,"pt":"text"|"b64","n":bytes,"p":payload}`

- `stream` is one of `pm`, `spot`, `ref`, `meta`, `outcome`, `ctrl`, and since revision 6 `book` (REST /book
  verifier evidence) and `pmb` (the optional pilot's second PM connection); each stream has its own chunk files.
- Revision 6: a received WebSocket message also carries `pf` = perf_counter_ns taken first in the callback (a
  different clock from `m`; both described in the session manifest's `clocks`). New kinds: `ping` (our text PING),
  `ctrl_pong` (a protocol pong), `reconnect_plan` (the adaptive wait, recorded before it starts), and in `book`:
  `http` (one REST attempt), `poll` (the logical-poll ledger) and `poll_summary`.
- `kind` is one of:
  - `msg`: a received application payload;
  - `sent`: a payload we sent; secrets are redacted;
  - `open`, `close`, `error`, `reconnect`: connection lifecycle;
  - `http`: a metadata or outcome request together with its response;
  - `status`: sink counters, liveness and clock status.
- `epoch` is the connection number within the feed. A new connection is a new epoch, and all ordering and
  validity statements are per epoch.
- `ordinal` is a local, strictly increasing counter assigned when the record is enqueued. It is local order only.
- `p` is the payload exactly as the WebSocket library delivered it. Text is stored as JSON-escaped text, which is
  reversible. Binary payloads are stored base64-encoded. Nothing is parsed or re-serialised.
- Build identity: `b` is the sha256 of the recorder sources, also listed with nonsecret configuration in the session manifest. Sanitize every credential-bearing reference publication before formatting/truncation: auth/send/receive/error/close/parse/loop diagnostics and all derived ctrl fields. Cover text, binary payloads and JSON-escaped credential echoes; derived op/channel/source/drop values must not bypass redaction. Record explicit redaction without reproducing the credential. Test decoded artifacts with dummy canaries and report scan counts/paths only. Preserve public market payloads exactly.

## Writer: frozen budgets

- **Queue.** A bounded in-memory queue of 200,000 records. Callbacks only enqueue. Track received, accepted, dropped/rejected, queued, in-flight, written and durable progress, plus oldest queued age and worker liveness. Give internally generated control records their own accounted category. Freeze and test byte/memory and drain budgets; a record-count limit alone does not establish them. QMS #102r1 prospective load amendment: retain the 2 s / 5 s maximum queue-age limits, 512 MB / 768 MB measured peak-RSS limits, zero loss and at least 95% of each declared PM/spot message and byte rate. Replace the former 10 s / 20 s total-drain limits with 10 s / 20 s queue catch-up AND a separate 60 s clean-finalisation limit, each enforced independently in load_test.py and printed in its limits/results. Time from producer completion without a polling-granularity grace period; report total elapsed stop time too. Exercise near-full 256 MB PM and spot chunks with compression backlog, not only a favourable rotation point. The former 10.3 s failure remains a failure of the former criterion; do not relabel it. Use the same declared limits and resource priority on the box. TimeoutStopSec=180 is an outer service ceiling; demonstrate a clean whole-process stop inside it.
- **Overflow.** When the queue is full, the record is not written. The overflow is counted per stream, and a
  `status` record marks the affected interval INVALID. Nothing is sampled silently.
- **Chunks.** Close chunks on the UTC hour or at 256 MB uncompressed. Hold exclusive namespace ownership before recovery/capture; use a new immutable raw session bound to the legacy session and refuse existing targets. Publish finalized files without replacement. During recovery retain the original abandoned spool unchanged and create a separate recovered-prefix artifact with original/tail hashes and incomplete-tail status. A recovery interruption must never destroy the only durable original. Preserve already-known failed manifests. Hard-link publication on the same supported local filesystem remains acceptable.
  - The open chunk is `*.part`. A closed chunk is gzipped to `*.jsonl.gz.tmp` and renamed atomically to `*.jsonl.gz`.
  - A manifest `*.manifest.json` is written atomically: sha256 and size of the gz, uncompressed bytes, line count,
    first/last ordinal, first/last receive time, counts by kind, and status (`complete`, `incomplete_tail` or
    `failed`).
- **Durability.** Flush every 1 s and fsync every 60 s and at close as scheduling targets, not a receipt-loss bound. Advance record durability only after successful data flush/fsync and durable creation of the required spool/session directory entries on the host filesystem. Preserve the original crash spool during recovery and publish derived recovery artifacts durably before retiring any sole evidence. Report queue age, failures and uncertain tails. Distinguish process-crash checks from untested power-loss guarantees.
- **Failures and shutdown.** Count and expose I/O, publication, recovery and worker failures; preserve partial/failed evidence and report a nonzero result. Make the running-state check, pending-ordinal registration and nonblocking queue acceptance atomic relative to close and writer acknowledgement; reject and account for unaccepted work. Verify termination of every WebSocket and side-stream producer, including timed-out joins, before final shutdown. A clean session requires stopped producers/workers, an empty queue and compression backlog, zero in-flight or pending accepted records, successful durability acknowledgement and closed accounting. Exercise an in-progress submission paused before enqueue while close runs, as well as a put begun after close. A raw failure must not silently discard the current legacy record.
- **Sync.** Only finalised `*.jsonl.gz` and `*.manifest.json` may be synced. `*.part` and `*.tmp` must be excluded.

## Validity rules for replay (`raw_replay.py`)

- **Book state per epoch and integrity failure.** A token's book is INVALID until its first trustworthy snapshot in that epoch. Replay must consume capture-integrity failures in both the session pre-scan and direct control-record path. Keep potentially affected books invalid throughout a coalesced PM loss interval and until a snapshot strictly after its last possible lost message; a snapshot between two losses is insufficient. Prefer ordinal loss bounds when available, retain receipt-time context, and reject conservatively when scope/order is uncertain. Do not infer PM loss from PM-only global ordinal gaps. Decode envelope payload types, including binary JSON, before applying events.
- **Price changes.** Each valid `price_change` entry replaces a level's absolute size; size 0 deletes it. Preserve original decimal strings in raw evidence but use exact numeric price identity in reconstructed ladders, so 0.5 and 0.50 identify the same level. Preserve batch/entry order. Unsupported sides and malformed or nonfinite levels are flagged and cannot silently become valid ask updates. Check venue BBO fields at the declared whole-message boundary. Declared conservative rule (revision 3): a disagreement with the venue's best fields, or a crossed rebuilt book, makes that book INVALID from the offending message until the next trustworthy snapshot; that message's top-of-book changes are not recorded; the excluded interval is reported with its duration, reason and values. Converging later is not treated as an explanation.
- **Subscription snapshots (revision 6, proposed, see "Live-data findings").** An epoch's first `book` event per
  asset is provisional: the book is excluded (`subscription_snapshot_provisional`) until the next in-stream `book`
  event for that asset in the same epoch. `BookReplay(provisional_subscription_snapshot=False)` gives revision 5.
- **What hashes and timestamps are.** PM hashes and timestamps are preserved and reported, but they are not a
  sequence counter. Gaps are proven only by PolyBolt `seq`/`dropped` (within a connection and channel) or by
  epoch breaks.
- **Liveness signals.** Implement separate last-received-payload, genuine-book, accepted-trade and successful-durable-write signals, plus queue age. The legacy combined accepted-event clock is not a payload clock, and an authentication error is not fresh reference-price data. Preserve legacy staleness behavior while adding accurate raw diagnostics. Acceptance must exercise these distinctions rather than infer them from generic heartbeat presence.

## Measured during the build (local Windows smoke run, 2026-10-08, 240 s in a busy period; not box evidence)

- **PM raw:** 196,918 messages in 237 s, 183.7 MB raw and 15.8 MB gzip. Sustained all day, that would be about
  6.7 GB/day gzip; a quieter average will be lower.
- **Spot raw** (Binance quotes and trades, Coinbase): 2.3 MB gzip in 240 s, about 0.8 GB/day at that rate.
- **Storage planning** before the soak measures it: the supplied busy PM and spot rates sum to approximately 7.5 GB/day before other streams. Provisionally reserve at least 8 GB/day for the new raw tree, plus legacy capture, the chosen retention/upload-outage horizon and open/compression staging with headroom. This is a planning floor, not a daily upper bound or confidence interval. Replace it with the measured all-feed development-day budget.
- **Book reconstruction:** 387,026 changes applied. In 60 short episodes (1–9 messages, 7 ms or less) the
  rebuilt best price differs from the venue's own `best_bid`/`best_ask` field. Revision 3 excludes such intervals
  under the declared rule above (smoke 3, 22 min: 474 exclusions, 53.8 s of book-time in total, the longest 6.9 s,
  every one closed by the next venue snapshot). Observed pattern, not an established cause: the venue sends
  `best_bid_ask` first and then several `price_change` messages with one venue timestamp, and each entry's best
  fields already show the state after the whole group.
- **Found and fixed:** finalisation fsynced the gzip through a read-only handle, which Windows rejects. The first
  smoke run marked every chunk `failed` and kept its part file, which is the designed failure path. Fixed by
  fsyncing through the writing handle.

## Revision 2: how each QMS #100 finding is repaired

Historical record; where revision 3 changes a mechanism, the revision-3 table below is the current description.

| Finding | Repair (file) | Regression test (test_recorder_v4.py) |
|---|---|---|
| B1 writer failures and shutdown | Sink states running → closing → closed or failed_shutdown. Open, encode, write, flush, fsync, close, compress and manifest steps are each guarded and counted. A record taken off the queue but not written is counted `unwritten` and marked INVALID in ctrl. `inflight`, `max_queue_age_s`, worker liveness and `rejected_after_close` are reported. `last_fsync_wall` and `durable_ordinal` advance only after successful fsyncs. A failed chunk's part is kept. The recorder stops producers before the sink, exits 3 and writes `clean: false` when the raw session is not clean (raw_capture.py; make_v4.py) | open failure, fsync failure, close timeout, late puts, overflow |
| B2 ownership | Exclusive per-namespace lock (`.writer.lock`; fcntl / msvcrt). A new raw session identity `<legacy session>_<8 hex>`; an existing session directory is refused. Chunk spools open with `x`, and gz files and manifests are published by hard link, so nothing is ever replaced. Only abandoned spools are recovered, with the original sha256, tail bytes and tail hash; a part that already has a manifest is not relabelled (raw_capture.py) | duplicate session, live ownership, abandoned spool, preserved failure |
| B3 replay validity | Recorded PM loss (overflow or write failure) invalidates every PM book from the loss until that token's next snapshot, both in-stream and from the loss start via the ctrl pre-scan. Prices are Decimal-keyed with the original strings kept. Payloads are decoded by type. Unsupported sides and malformed or non-finite levels are flagged. Venue best fields are compared after each whole message, with open discrepancies reported (raw_replay.py) | loss invalidation (both paths), numeric identity, binary payloads, bad sides |
| B4 outcome identity and finality | Gamma, CLOB and chain each map to a winner TOKEN ID with identity checks. The payout vector and the slot → position mapping (getCollectionId / getPositionId) are read at one finalized block (chain id 137, number and hash recorded), with EIP-1898 `blockHash` binding across provider fallback. `final` requires that chain evidence and no conflicting token; other states are `observed_unconfirmed`, `pending`, `conflict`, `split_payout` and `identity_mismatch` (ref_meta_outcome.py) | token-identity conflict, finality, block binding |
| B5 durable ledger | Register captured markets durably and retain terminal observations in an outbox before publishing. Bind each acknowledgement to both immutable raw-session identity and ordinal. After restart into a different session, republish retained evidence unless its old durable record has actually been verified; do not acknowledge it with a new session's ordinal. Stable evidence IDs may deduplicate retries. Retire only after those exact records are durable. Keep corrupt-state disclosure and deferred polling after 6 h. | actual process crash with accepted-but-unwritten terminal evidence, new-session ordinal collision, republish/retire, registration, corruption and deferral |
| B6 credentials | `_safe()` is applied to every error, close, parse, loop and subscribe diagnostic. The auth send failure records the exception type only. A credential echoed in a received payload is replaced and reported (`ref_payload_redacted`) (make_v4.py) | canaries on auth, error, close and receive paths in raw and legacy output |
| B7 reference supervision | PolyBolt states: configured, auth_sent, authenticated, subscribed, live, auth_backoff, unavailable. Auth retry uses exponential backoff with at most 6 attempts, then `reference_feed_unavailable` and the feed stops. A 20-s auth timeout and 60-s data staleness force reconnects. Seq gaps, `dropped` and the served source are reported per channel. BIN_TRADE is staleness-supervised (make_v4.py) | retry/backoff/unavailable, timeout and staleness, seq/drop/source |
| F clocks | Separate payload, book and trade clocks, plus the reference state, in the ctrl heartbeat. Legacy staleness semantics are unchanged | payload clock |
| Procedure | Self-contained package (`reference_v3/`, pinned). The drop test covers every enabled feed. The analyser fails on gate failures. The load test enforces frozen budgets and adds spot load | staged package, drop test |

## Revision 3: how each QMS #101 finding is repaired

| Finding | Repair (file) | Regression test (test_recorder_v4.py) |
|---|---|---|
| R1 stranded accepted record; producer termination | `put_tracked` does the running-state check, ordinal, nonblocking enqueue and pending registration in ONE step under the sink lock, so `close()` cannot overtake an admission. `clean()` also needs an empty queue, no in-flight, pending or compression work, and per-stream accounting that closes (`received + internal == written + dropped + unwritten + rejected`; status field `accounting`). `WsFeed.stop()` returns whether its thread ended; reaped PM feeds stay in `RollingManager.retired` until their threads are verified dead (a lingering one is reported); shutdown keeps every producer reference (PM incl. reaped, BIN, CB, BIN_TRADE, POLYBOLT, metadata, ledger), joins each up to 10 s more, and a live one makes the session not clean (`producer_stop_timeout`, exit 3) (raw_capture.py; make_v4.py) | the paused in-progress submission while close runs; clean conditions; stop() verdict; reaped feeds retained; a lingering producer → exit 3 and `clean: false` |
| R2 restart acknowledgement collision | Outbox entries carry the raw SESSION and a stable `evidence_id` (sha256 of the payload, also inside the published record). An entry acknowledged by another session, or not accepted, or lost, is republished in the current session; the entry retires only when every record is durable in the session that acknowledged it. Ledger state version 3 (version 2 is read) (ref_meta_outcome.py) | a real child process paused, killed with `os._exit` after accepting four outcome records; a new session's unrelated ordinals 1–4 do not retire the market; the evidence is republished with the same IDs and only then retired |
| R3 loss interval end ignored | Loss records carry `first_o/last_o` with `first_t/last_t`. Every PM book is invalid from the interval's start; a snapshot restores validity only when strictly after the last possible lost record (ordinal, else time). Undeclared gaps in the session's global ordinals are treated as loss (a non-PM interval explains a gap only when all declared counts account for every missing ordinal). The in-stream path applies the same rule and retracts top changes recorded since the loss start (raw_replay.py; raw_capture.py) | Astra's fixture in both time and ordinal form; in-stream retraction; an undeclared gap |
| R4 credential echoes in derived and binary paths | The PolyBolt adapter derives every textual form of each credential (plain, JSON-escaped with and without `\/`, fully `\u`-escaped) and scrubs every derived ctrl field, every lifecycle row and every non-`msg` raw record BEFORE truncation. Received text AND binary payloads are checked, also after JSON decoding; an echo is replaced (re-serialised when escaped beyond the known forms; binary stays binary) and `ref_payload_redacted` is published. Public PM payloads are untouched (make_v4.py) | dummy canaries containing `/` and `"`: a long secret echoed as `op` (derived + truncated), a binary echo, escaped-slash, fully unicode-escaped and partially escaped echoes, an error repr; the decoded artifacts contain no form of any canary |
| R5 reference supervision | States connecting → auth_sent → authenticated → subscribe_sent → live, plus auth_backoff and unavailable. Every state before `live` times out (20 s); a subscribe-send failure, a rejected auth, a server `error`, an unconfirmed subscription (no frame on a channel) or a stale channel (60 s, per channel, reset on every reconnect) is a failure; 6 consecutive failures without reaching `live` → `reference_feed_unavailable`, the feed stops, and a slow re-probe starts a new bounded cycle after 300 s. `live` needs a frame on BOTH channels in the current epoch (the documented one snapshot frame per subscription). Every non-snapshot data frame's `payload.source` must contain the expected provider (`--ref-expected-source`, default `chainlink`); mismatches and missing sources are reported each time they appear in a new form, and an earlier good frame never qualifies a later one. [Corrected in revision 4: the `provider` values ARE documented — `chainlink` or `pyth`; see the revision-4 table.] (make_v4.py) | subscribe-send failure; every handshake state's timeout; unconfirmed TWAP; one live channel masking a stale one; per-epoch reset; source on every frame; rejected auth → unavailable → re-probe |
| R6 gates reporting unverified PASS | analyse_capture.py rewritten: G1 one-to-one chunk ⇄ manifest (both directions) with bindings and no unexpected file; G2 record bindings, unique ordinals, written + lost == issued, sink accounting; G4 compares the ACTUAL legacy rows (PM book incl. keepalives, trades, BIN, CB, parse errors) with their projection from raw under the recorded throttle/depth/keepalive schedule, with lifecycle rows excluded and counted; G5 lists exclusions and loss intervals; G6 verifies each feed active at the forced drop recovers (PM snapshot, spot message, both reference channels) and every PM epoch with messages has a snapshot, and qualifies both reference channels on the raw frames; G7 requires start, reconnect, ≤ 2 × refresh and end observations; G8 PASS only for block-bound finals, NA for accounted pending; overall PASS / INCOMPLETE / FAIL by declared profile (`--profile public|reference`), exit 0/2/1. MetadataCollector retries a failed fetch twice (every attempt kept). load_test.py requires measured RSS and achieved message AND byte rates ≥ 95 % of the declared targets (payloads padded to the measured 625 B PM / 122 B spot); unknown RSS is FAIL (UNQUALIFIED only with `--allow-unmeasured-rss`) | baseline (PASS reachable only with a final outcome; NA → INCOMPLETE), reference profile without the feed → FAIL; the four QMS #101 packets: removed legacy rows → G4 FAIL, corrupted legacy bid → G4 FAIL, unmanifested chunk → G1 FAIL, closed mismatch → excluded and listed |
| R7 recovery truncating the sole original | The abandoned spool is never modified: its complete-line prefix is copied and fsynced into `<stem>.recovered.jsonl.part`, finalised as `<stem>.recovered.jsonl.gz` + `.recovered.manifest.json` (original size/sha256, prefix bytes, tail size/sha256, `original_kept`), and the derived copy is removed after publication; a leftover derived copy of an interrupted recovery is set aside and the recovery redone. New namespace/session directories and every new spool have their directory entries fsynced (POSIX) before records in them count as durable (raw_capture.py) | original bytes unchanged after recovery; recovery happens once; an interrupted recovery is redone from the untouched original |
| G4 keepalive race (found while building R6) | On the real smoke-3 capture, one UP row of one message was absent from the actual legacy log: the main-thread keepalive for UP ran while the feed thread was inside that message (after its book update, before UP's throttle check) — a v3 race, unchanged in v4. The projection places each recorded keepalive group at the first admissible position that reproduces the recorded rows of the affected span (wall time first; then before or inside one of the last 3 messages within 1 s); each placement is a possible execution of the handler, off-default placements are counted, and no admissible placement → mismatch → FAIL (raw_replay.py) | a reproduced race resolves with one counted `inside` placement; a corrupted keepalive matches no placement |

## Revision 4: QMS #102 interim findings and the documented PolyBolt protocol

Sources: docs.polymarket.com/api-reference/live-data/overview and the machine-readable contract
`https://ws-live-v2.polymarket.com/asyncapi.json`, both fetched 2026-10-08. My revision-3 statement that the
subscribe acknowledgement and the provider values were undocumented was wrong. The default Chainlink subscription and acknowledgement/source checks follow those documents. The inherited reconnect loop still waits a fixed 1.5 s after ordinary closes, rather than implementing every documented code-specific backoff/jitter recommendation. The slow retry of refused credentials is our availability policy, not a claim that unchanged credentials have become valid. With --ref-provider pyth, the TWAP channel remains Chainlink-only; the current single expected-source setting does not qualify that mixed-provider configuration.

| Finding | Repair (file) | Regression test (test_recorder_v4.py) |
|---|---|---|
| C1 partially escaped credential echo (e.g. only the first letter `\u`-escaped) stored and missed by G9 | The adapter decodes the JSON and looks for the plain value in every decoded string (key or value), then re-serialises scrubbed; G9 decodes every JSON document, line and raw payload (text or base64) the same way, besides the textual forms (make_v4.py; analyse_capture.py) | the QMS #102 partial escape, text and binary, redacted and found by the decoded check; a reference packet with that echo → G9 FAIL |
| C2 keepalive placement contradicted by the recorded clocks | Check monotonic admissibility on EVERY placement path, including the no-search default. A rejected search must never become a successful wall-time fallback. Count unplaceable keepalives and make G4 FAIL whenever either v3 or v4 has an unplaceable group, even if their returned row multisets equal the actual rows. Keep the bounded search, disclosed off-default placements and conservative failure on an unmodelled schedule. | Both the original QMS #102 deletion example and QMS #102r1 clock_fallback must FAIL G4; valid wall-time and clock-admissible race examples must still pass |
| C3 `not-chainlink` accepted by a substring rule; a stale or unavailable reference feed qualified | Source must EQUAL the expected provider (case-insensitive) on every frame, live points and snapshot batches alike. G6 qualifies each channel over the whole session from the raw frames: frames present, exact source on all, a `subscribed` acknowledgement in every epoch with frames, no gap from the feed's first open to the session stop above the stale limit, and no `reference_feed_unavailable` event (make_v4.py; analyse_capture.py) | exact source incl. snapshot batches; gate packets: healthy reference → PASS, stale/unavailable → G6 FAIL, wrong source → G6 FAIL |
| Protocol | `live` needs a `subscribed` acknowledgement AND a frame on both channels in the epoch. `provider: chainlink` is pinned on `price.crypto` by default (`--ref-provider chainlink|pyth|""`; `price.crypto.twap` is Chainlink-only); an acknowledgement naming another provider (only sent while the server's provider selector is enabled) is reported as `ref_provider_not_expected`, and the per-frame source check decides qualification. Error acknowledgements: `auth_unavailable` → backoff and re-auth on the same connection (≤ 6 auth frames, below the documented 8); `auth_invalid`/`auth_expired` and `bad_op`/`bad_channel`/`bad_filter` → unavailable with the 1,800-s retry (no loop on refused credentials or a wrong request); `auth_required` → re-auth; `sub_limit`/`rate_limited`/`auth_attempts`/unknown → failure and reconnect. Close 4001 and 4008 → unavailable with the 1,800-s retry; others reconnect. `--ref-stale-s` (default 60) is now a recorder argument (make_v4.py) | acknowledgement gating; documented error and close codes; provider mismatch reported |
| Enqueue failure other than a full queue | Counted as `unwritten` + `failures["enqueue"]`, marked as a write-failure loss interval and returned as (ordinal, False); never raised into a producer (raw_capture.py) | injected enqueue failure: counted, accounting closes, session not clean |
| Exclusion summary (QMS #102r1 correction required) | An exclusion ends at a trustworthy snapshot or the recorded end of that connection epoch, not its last received message. Track explicit close/reconnect/reap/session boundaries and record the endpoint used. A last epoch with a recorded close is closed; only an interval lacking an observed endpoint is right-censored. If only message-span lower bounds are implemented, name and qualify them as such, never as total excluded book-time. Withdraw the claim that 48.5 s is the verified epoch-bounded total until the corrected calculation is rerun. This changes qualification metrics, not the preserved raw messages. | Exclusion at t=3 and recorded close at t=10 has duration 7 s and is closed, with or without a later epoch; an absent closing boundary is censored |
| Test robustness | The overflow test now sums the coalesced loss records (one per flush interval) and checks their ordinal bounds cover every dropped record; it had assumed exactly one record, which is timing-dependent | — |

## Revision 5: QMS #102r1 repairs

| Finding | Repair (file) | Regression test (test_recorder_v4.py) |
|---|---|---|
| P1 G4 accepted a clock-rejected fallback | The clock check applies on every placement path, including the no-search default; a group that no admissible placement reproduces, or whose only position the clocks contradict, is counted in `keepalive_unplaceable` (injected only so the projection can continue); G4 FAILS when either the v3 or the v4 projection has one, whatever the row multisets say (raw_replay.py; analyse_capture.py) | Astra's impossible default placement (searched and no-search paths) → unplaceable; Astra's clock_fallback packet → G4 FAIL and overall FAIL; the genuine race still passes (existing test) |
| P2 exclusion endpoint | `close` and `reconnect` raw records end a connection epoch, `open` starts one; an exclusion without a later snapshot ends at its epoch's recorded close/reconnect, else at the next epoch's recorded open — both observed endpoints; with neither it is right-censored and only a lower bound is reported, separately. Summary fields: `excluded_seconds_observed(_max)`, `exclusions_ended_at_recorded_epoch_end`, `exclusions_censored`, `excluded_seconds_censored_lower_bound`; the G5 qualification string reports both. The revision-4 "48.5 s" figure is withdrawn and recomputed below (raw_replay.py; analyse_capture.py) | disagreement at t=3 and recorded close at t=10 → 7 s observed, with or without a later epoch; no recorded end → censored lower bound; no close but a next open → ended at the next open |
| D1 load split (approved prospectively) | `--max-drain-s` removed; `--max-queue-drain-s` (10 s 1x / 20 s 2x) from the last producer's own completion time to an empty queue with nothing in flight, and `--max-finalise-s` (60 s) for final fsync + compression + manifests, gated independently; total stop time reported; `--finalise-stress` fills the PM AND spot open chunks to 95 % of 256 MB before closing (load_test.py) | measured locally: two 255 MB open chunks finalised in 12.4 s (41 MB/s), queue catch-up 0.08 s, RSS 135 MB, no loss |
| QMS #102r2 interim (revision 5b) | `unit-info` now follows systemd precedence — EnvironmentFile= settings override Environment=, a later file overrides an earlier one, explicit arguments win over both (revision 5 had file vs Environment= reversed, so it could report the wrong production settings). `health` searches growing tails (256 KB → 64 MB or the whole file) for the newest heartbeat (a fixed 256 KB tail could miss it in a busy log and falsely stop the smoke) (rv4_tools.py) | precedence: file over Environment=, later file over earlier, argv over both; heartbeat found ~1 MB back, absent heartbeat → None |
| H1–H5 handover | AWS_HANDOVER_PHASE_A.md keeps Astra's requirement text per section and adds exact commands that use the pinned `rv4_tools.py`: `provision-creds` (exactly the three API values, fail-closed character set so no quoting is ever needed, root:root 600, refuses to overwrite, prints counts/lengths only) and `selftest-creds --systemd` (dummy values incl. quotes, backslashes, `$`, spaces refused; a real systemd EnvironmentFile round trip); `unit-info` (allowlisted projection of a production unit; secrets in arguments, Environment= and EnvironmentFiles never emitted); `pid-check` (alive + start time before/after probes); `probe` (runs as the dedicated user `rv4capture` inside the sandbox; open-attempts on the bot .env, /etc/recorder_v4.env and /proc/<pid>/{environ,root/...,cwd,mem} that never read content; writable data dir, read-only package, websocket import, TLS, distinct UID, no POLY_API_*); `scan` (in-process: textual forms, gzip, tar members streamed one at a time, whole-document and per-line JSON, raw1 envelopes incl. base64, every decoded string; 1 = hit, 2 = scan error) with `selftest-scan` fixtures; `health` (production log growth incl. UTC-day rotation, heartbeat age, free disk, MemAvailable; stops ONLY the named private unit on a breach); `select-session` (exactly one) (rv4_tools.py) | credential parser fail-closed and round trip; unit-info drops every secret; probe never prints content and fails on an opened file; scanner fixtures (partial escape, binary envelope, stderr-only, tar-member-only, gzip, corrupt gzip, bad base64, unreadable path); growth rule across day rotation |

## Revision 6: QMS #103 data-completeness design, as amended by #103r1

Goal (operator): catch every change the public feed delivers, as fast and as finely as possible, with ONE collector
(the market WebSocket); REST is a lightweight verifier; a second connection only if it demonstrably adds events.

| Requirement | Implementation (file) | Tests / evidence |
|---|---|---|
| R3 text heartbeat | PM connections send a TEXT `PING` every 10 s (first ≤ 5 s after open; timers per epoch) from a per-feed heartbeat thread that joins shutdown verification; each send is a raw `ping` record (opcode text); the server's `PONG` is an ordinary received message; protocol pongs are `ctrl_pong`. run_forever's protocol pings stay (transport liveness). Revision 6b (QMS #104 P6): G6 checks the cadence of every PM epoch on the recorded monotonic send times — first PING at most min(5, interval/2) + tolerance after the open, consecutive sends at most interval + tolerance apart, the last send at most interval + tolerance before the epoch end (a censored end without a recorded close is the feed's last record), a text PONG for every PING but the last, opcode text throughout — with the declared scheduler tolerance HB_TOL_S = 1.0 s; text PING/PONG counts are kept apart from protocol pongs (make_v4.py; analyse_capture.py) | fake socket: opcode = ABNF.OPCODE_TEXT; local WS server sees opcode 1 frames; the saved burst-at-start example fails the whole G6 gate; live smoke cadence below |
| R4 adaptive reconnect | PM only: ≥ 30 s of delivered data → next attempt after 0–100 ms and backoff reset; otherwise 0.5, 1, 2, 4, 8, 16, then 30 s (+0–20 % jitter); a refused handshake's Retry-After (delta-seconds or HTTP-date) is honoured in full without a cap (revision 6b, QMS #104 P4); interruptible by stop(); a failed attempt never counts as healthy, and only a validated PM event (`event_type`) starts the healthy clock. Every other feed keeps v3's 1.5 s. `reconnect_plan` records delay, step, healthy seconds and the close/error reason; G6 reports plan → open → first book per reconnect (make_v4.py) | policy sequence incl. server delay and reset; Binance keeps 1.5 s; live: forced drops reopened in 0.20–0.25 s |
| R5 clocks | `pf` first in the callback; session manifest `clocks` (implementation, resolution, monotonic/adjustable, 5 paired wall/mono/perf samples, at start and stop) and `chronyc tracking` when available; the clock ctrl record carries the same. Stamps are complete-message callback times, not NIC or exchange times | envelope carries `pf`; Windows: monotonic GetTickCount64 15.6 ms, perf_counter QPC 100 ns (recorded, not assumed for the box) |
| R6 receive-path latency | latency_harness.py: paced local WS server (separate process) with message ids and send stamps into the REAL receive path, legacy handler + EventLog, RawSink (fsync, rotation, gzip), keepalives, optional 2nd connection and spot load; bounded histograms. Measured finding: websocket-client's pure-Python UTF-8 validator runs before the callback (0.17 ms per 600 B message, 1.7 ms per 6 KB snapshot); PM connections now take each complete message undecoded WITH its opcode (`on_data`; revision 6b, QMS #104 P3) and decode TEXT with CPython's strict codec right after the stamps; BINARY stays bytes (`--pm-utf8-check codec`, default; `library` = v3) | results below; real local WS server: identical octets as TEXT and BINARY keep their types, invalid TEXT is kept as bytes with a protocol error and a reconnect, fragmented messages are delivered once with the real opcode |
| R7 socket facts | every `open` record: websocket-client version, TCP_NODELAY, negotiated extensions (none) | live: tcp_nodelay 1, extensions null |
| A1–A4 REST verifier | book_poller.py: one series per (condition, asset) from registration to reap; slot k due at t0 + 15k s (monotonic); triggers registration (coalesced into slot 0), reconnect (first snapshot of that connection's epoch or 2 s), window end (registered at registration; survives a reap); coalescing recorded; 2 workers, 1 in flight per asset, 64 pending, 1 req/s burst 4 incl. retries, 10 s timeouts, retries at 2 s / 5 s within 40 s of due, Retry-After defers the asset, 4xx≠429 kept as unavailable; every attempt is a `book`/`http` record with the exact body (text when valid UTF-8, else base64), length, sha256, kept headers, completeness (incl. Content-Length mismatch), wall/mono/perf times and both connections' epochs at request and response; the ledger (`poll`, `poll_summary`) closes at shutdown; a stuck worker makes the session unclean. `book` is in STREAMS, manifests, accounting, recovery, scanners and pins | schedule without drift; retry/budget/cutoff/refusal/Retry-After; reconnect waits for the snapshot; window end after unregister; stuck worker → unclean; exact bytes / error body / short body |
| B1–B5 G10 | book_verify.py: per connection, arrival order, state after each complete event dictionary (raw ordinal + index), loss and exclusion rules applied, never sorted by venue time; candidates have EXACTLY the REST timestamp, the epoch covering request and response, and a holding interval meeting [req − 5 s, resp + 5 s]; Decimal maps per side, all levels; first identity-valid attempt selected without looking at agreement; classes in precedence; ledger closure, lifecycle accounting, coverage per full window (≥ 2 windows; ≥ 95 % identity-valid, ≥ 90 % comparable primary) | B5 fixtures: same-millisecond intermediate state, timestamp inversion, no candidate, quiet book, epoch-spanning response, wrong identity, repeated/missing levels, numeric aliases, 0.01 size difference, > 999 levels with a difference at depth 1,100, loss + endpoint equality, selection independent of agreement, open ledger |
| C1 / R2 | REST never ends a WS loss/exclusion, never supplies book state, never throttles the collector | by construction; G10 only reads |
| R1 pilot | `--pm-backup` (off by default): `PMB:<slug>` in stream `pmb`, raw-only, own epochs/heartbeat/reconnect/staleness/first-book clock; no legacy rows; attached to the REST poll for its own comparison; `--drop-plan` forces drops of pm / pmb / all. pair_compare.py measures backup-only events by exact event identity with multiplicities (inside/outside primary gaps, start/stop edges separate, subscription snapshots and ambiguous identities not claimed), arrival differences and storage | synthetic pair test; live smoke results below |
| T1 registry | ref_meta_outcome.MarketRegistry: `market_registry.json` per namespace — every captured market (condition, slug, question, window, both assets with the venue's labels, every capture span, metadata versions by body hash, protocol fields as returned, `backfill.chain_trades` pending/completed/unsupported/failed) and every nominal window discovery never produced (90 s after its start); corrupt state set aside and reported; `export_backfill()` lists the work. G7 requires every captured market registered with this session's span | registry test incl. corruption |
| M1 clob-markets | `/clob-markets/{condition_id}` at every metadata trigger, kept verbatim; G7 requires identity-valid observations; `itode` values reported, absent fields stay absent | live: `itode: true`, `fd`, `mts`, `mos`, `v: "v1"` on BTC m15 |
| D1 / S1 / X2 | legacy depth/throttles unchanged; raw uncapped; spot L2 not added; m15 only | unchanged |
| X1 load | load_test.py adds the `book` stream and, with `--pm-backup`, `pmb` at the PM rate; `--finalise-stress` fills every configured stream's chunk | results below |

### Live-data findings and measurements that need Astra's ruling (QMS #104)

1. **Subscription-snapshot race (found by G10, 2026-10-09).** The forced reconnect of the backup connection got a
   subscription snapshot with venue time …851887, while a change of the same level at …851895 — received by the
   primary 20 ms before that snapshot arrived — was never delivered on the new subscription. The rebuilt book stayed
   wrong (0.24 ask 726.07 vs the venue's 721.07) until the next in-stream `book` event; REST observed the venue state.
   So a reconnect loses not only the disconnected interval but possibly changes published between the snapshot and
   the start of the delta stream. Proposed declared rule, implemented and on by default in raw_replay
   (`subscription_snapshot_provisional`): each epoch's first `book` per asset is provisional; the book is excluded
   until the next in-stream `book` event for that asset (measured cost: typically < 3 s per reconnect and asset,
   up to ~50 s on quiet prefetched markets). Consequence: the A1 reconnect poll, which fires at the first snapshot,
   now always falls in the provisional interval (class loss_or_exclusion). Options: keep; or trigger the reconnect
   poll at the first in-stream `book` event instead.
2. **G10 precedence interpretation.** The precedence is applied to the same-timestamp evidence: loss_or_exclusion
   when a same-timestamp candidate is invalid, when an event with exactly the REST timestamp was not applied because
   the book was invalid, or when there is no valid candidate while the book was invalid inside the window; a valid
   exact-timestamp match is compatible, and a mismatch of valid candidates is FAIL, even when an unrelated
   millisecond exclusion lies elsewhere in the ±5 s window (exclusions on live data last 1–5 ms; counting any
   overlap made 12 of 32 polls uncomparable in a 210 s smoke).
3. **UTF-8 validation moved into CPython's codec** (R6 measured change, above), corrected in revision 6b (QMS #104
   P3): the receive boundary is `on_data`, which carries each complete message's opcode, so a BINARY frame stays
   bytes even when it is valid UTF-8 (the revision-6 path would have stored it as text). websocket-client passes the
   continuation opcode for a message that arrived in fragments; for this connection only its reassembly step is
   wrapped so the message's real opcode is delivered (if the library internals differ, such a message is recorded
   as `fragmented_message_opcode_unknown` and decoded only when strictly valid). An invalid UTF-8 TEXT message is
   stored as the received bytes, recorded as an `invalid_utf8_text` protocol error and the connection is
   reconnected (the library would close it with 1007), so a replay treats it as an epoch end. Applies to PM
   connections only.
4. **Holding-state endpoints.** An unchanged book can remain a candidate throughout an observed live epoch. End it at a recorded close/next open, or cap it at the observed capture endpoint and label an unknown exact endpoint censored. Absence of a later update is not evidence of validity after capture ends.
5. **One-connection-only observations before a natural close (v6smoke1).** Independent replay of the pinned raw messages finds 667,968 matched event occurrences, 80 primary-only occurrences, and 2,088 backup-only occurrences over the capture: 1,993 price_change dictionaries, 7 last_trade_price notifications, 64 best_bid_ask events, 4 new_market events and 20 book snapshots. In market 1791540000 the backup-only total is 1,139: 1,068 price_change, 5 last_trade_price, 52 best_bid_ask, 2 new_market and 12 book. The original gap classifier reports 670 non-book occurrences outside and 457 inside its recorded primary gaps for that market; 1,185 and 707 are run totals, not that market's totals. Recompute those timing partitions after correcting gap construction and event categories. These observations show information added by the second connection, including a cluster before a close; they do not establish a server-side cause or a universally sufficient pre-close exclusion margin. Streams remain separate; permanent dual capture still requires the box pilot, a natural development soak and the capacity decision.
6. **Latency harness (R6) on the workstation (Windows, indicative only; 120 s, 1,316 msg/s plus 400-message bursts
   every 5 s, fsync 60 s, 256 MB chunks; real-PM calibration: max 61 msgs in 10 ms, 382 in 100 ms, 2,112 in 1 s;
   mean 413 msg/s).** Send→callback p50/p95/p99/max: library UTF-8 0.35/32/154/204 ms → codec 0.08/9.5/58/73 ms;
   2x 0.22/0.8/50/90 ms; two connections: primary 0.15/21/99/120 ms; the slow-legacy fixture (every 20th legacy
   write +5 ms) changes nothing measurable (0.08/10/55/72 ms), so the legacy writer stays on the WS thread. The
   durability bookkeeping held the sink lock up to 14 ms at 2x; it is now bounded (batches of 4,096, issue-ordered
   deque): max hold 1.2–1.5 ms in three repeats. Remaining waits of 15–30 ms are interpreter-lock/scheduler waits
   (no thread held the sink lock > 2 ms); the gzip verification loop now works in 1 MB blocks. p99 ≈ 50 ms is the
   synthetic 400-message burst draining at ~0.15 ms per message. No id was ever lost; every sink closed clean.
7. **Analyser memory.** analyse_capture materialises the capture: 4.4 GB peak for the 46-min two-connection smoke.
   It cannot run under the box's MEMMAX; the handover's fallback (hash-verified copy analysed on the workstation)
   becomes the primary path. Day-scale analysis needs a streaming analyser (not in this revision). Revision 6b: the
   on-box secret scanner also read whole files (1,091 MB peak on v6smoke2, above the box's whole MemAvailable); it
   now streams contents above 16 MiB (44 MB peak, identical results; see the revision-6b section).
8. **REST `timestamp` can lag the book it returns (final-build smoke v6smoke2, 46 min, 11:40–12:26 UTC).** G10
   FAILED on 4 polls (2 per connection; polls 47/48, the two assets of one market at one moment): both connections'
   same-timestamp states agree with each other and disagree with REST at depths 6–34. Each REST book is EXACTLY equal
   to the WS state after ordinal 87416 (primary; 87405 backup), whose venue timestamp is 4 ms (asset …400891, REST
   ts …242004) and 6 ms (asset …773361, REST ts …242002) LATER than the REST timestamps; the WS delivered those changes
   at wall …242.009, before the REST responses (…242.017/.024). So the REST field is not "the time of the last change
   included" in every case (it appears not to advance on the mirrored entry of a paired change). Under the frozen B2
   convention this is a comparable mismatch and G10 FAILS; I have NOT widened anything. book_verify now reports, as a
   diagnostic only, valid same-epoch states 1–50 ms AFTER the REST ts that equal the REST book
   (`diagnostic_equal_at_later_ts`; all 4 mismatches have one). Question: treat the REST ts as a lower bound
   (candidates with venue ts in [REST ts, REST ts + δ] whose holding interval meets the window), or keep the strict
   convention and accept these as FAIL evidence of REST semantics?
9. **Final-build smoke v6smoke2 otherwise:** clean session; pins match (G3 PASS); G1, G2, G4 (4 PM feeds equal,
   keepalive_unplaceable [0,0]), G5, G6 (drop plan pm/pmb/all all recovered; heartbeat ok), G7 (itode True on all 4
   markets; registry complete), G8 PASS; REST 438/438 completed, ledger closed; G10 classes pm {compatible 398,
   loss_or_exclusion 30, uncomparable_epoch 8, mismatch 2}; one full window's comparable fraction 0.883 < 0.90 (7
   provisional/loss slots per asset after the forced drop), the other 1.0. Pilot: matched 921,673; backup-only 36
   inside 0.544 s of primary gaps, 8 outside, 103 at edges; primary-only 11; no natural close occurred, and no
   silent-loss episode (finding 5 did not recur). Arrival backup−primary p50 −0.17 ms, p95 99 ms, p99 234 ms.
   Analyser peak RSS 7.0 GB (336 s).
10. **Phase B Drive sync (rv4_tools `sync`; NOT approved for use, QMS #104 D1, corrected in revision 6b).**
   Finalised chunks + manifests (uploaded `--immutable`), the session manifest and the registry go to
   `drive:Recorder v4 raw/<namespace>/<session>/`. Every uploaded chunk and chunk manifest is verified by Drive's
   md5; the mutable session manifest and registry are uploaded WITHOUT verification (the revision-6 text claimed
   every file was verified: wrong); a run with nothing to verify reports NOTHING_VERIFIED (exit 2), never PASS.
   `--prune` would delete a local chunk + manifest only when both are verified and older than `--retain-days`; it
   stays unused, and sync is not invoked in Phase A. Before Phase B: verify stable snapshots of both mutable objects
   against the remote, serialize overlapping jobs, validate every manifest-relative path, bind deletion logs to exact
   object hashes, prove failed/tail/recovery evidence stays recoverable, and settle UID/token access, capacity and
   outage runway. Operator facts (2026-10-09): Drive 100 GiB, 50.5 GiB free (~16 days at ~3 GB/day; capacity
   decision deferred by the operator); the box's root disk 48 GB with 10 GB free (9.1 GB earlier that day).

## Revision 6b: QMS #104 repairs

Astra's #104 verdict was REVISE for both the package and the handover. Every required change, ruling and literal
replacement is listed with its repair; the preserved counterexamples are regressions in test_recorder_v4.py
(106 tests pass). Original captures, reports and their failures are kept unchanged (v6smoke1/2 `pair.json`,
`analysis.json`, `g10.json`); the rev6b outputs are separate files.

| #104 item | Repair (file) | Regression / evidence |
|---|---|---|
| P1 shutdown | the legacy log, mgr.stop_all and BIN/CB stops are each guarded; `_raw_shutdown` runs every component step (feeds, metadata, ledger, REST poller, registry census, registry close, producer verification) under its own guard, records failures as `cleanup_errors`, and in `finally` always writes the ctrl records, closes the raw sink and publishes the session manifest; clean = sink clean and every producer stopped and no cleanup error; exit 3 otherwise. Registry/ledger side calls of the manager record `side_ledger_error` instead of raising (make_v4.py) | `test_a_failing_registry_never_bypasses_the_raw_shutdown` (the saved registry write failure in a full Recorder.run: records drained, workers stopped, manifest clean=false, exit 3) |
| P2a schedule | the expected slots are derived from each series' registration clock, period and recorded scheduling end (`scheduling_stop_m`, also on unregister and shutdown), intersected with its window, and reconciled one-to-one against created/coalesced/refused/terminal records; duplicates, missing series of captured assets and zero-record attempts fail the ledger; coverage uses the derived denominator (book_poller.py, book_verify.py) | `test_g10_missing_scheduled_slots_fail_instead_of_shrinking_the_denominator`; Astra's saved two-window packet: FAIL, "240 expected periodic slots have no logical record", and every full window keeps its 60-slot denominator per asset (valid fraction 1/60). [Corrected at QMS #104r2: registration is at w−1, period 15 s, recorded end w+901, so the 61 slots of a series fall at w−1 … w+899 — none exactly at the end; the 244 total slots include four pre-window slot-0 slots, the nominal windows hold 240, four were present: 240 missing = 236 nominal + 4 pre-window. My earlier "61st slot exactly at the end" explanation was wrong. Inclusive scheduling-end accounting is accepted because the poller materialises every slot due at or before that end; window coverage stays half-open.]; v6smoke2 recheck: 320 expected slots, 0 missing, 60 per asset in each full window |
| P2b identity | every HTTP attempt is identity-checked; a wrong condition/asset in any complete response is a fatal `identity_failures` entry, whatever a retry returns | `test_g10_a_wrong_identity_survives_a_successful_retry` |
| P2c alignment | skipped (invalid-book) evidence keeps ordinal, receipt clock and invalid interval and is subject to the same feed/epoch/token and ±5 s rule as valid candidates; holding states end at a recorded close/next open or are censored at the capture end (`censored_candidates`); overlapping valid and invalid same-time candidates are reported as `ambiguous_valid_and_invalid` | `test_g10_out_of_window_invalid_evidence_cannot_excuse_a_mismatch` (the saved packet is a mismatch); `test_g10_quiet_book_holds_within_a_live_epoch_and_is_censored_at_capture_end` |
| P3 receive path | `on_data` with the opcode; stamps first; strict TEXT decode; BINARY kept as bytes; reassembly opcode restored; invalid TEXT stored as bytes + `invalid_utf8_text` + reconnect (finding 3 above) | `test_codec_receive_path_preserves_opcode_fragments_and_invalid_text_on_a_real_socket` (real local WS server: identical octets as TEXT and BINARY, invalid TEXT, fragmentation; one delivery each, legacy unchanged); latency rerun below |
| P4 HTTP / reconnect | Content-Length is checked against the received encoded octets; `parse_retry_after` takes delta-seconds and HTTP-dates and rejects malformed/non-finite values; the WS Retry-After has no cap and is interruptible; only a validated PM event starts the healthy clock | `test_retry_after_forms_and_safe_failures`, `test_poller_honours_a_long_retry_after_and_survives_garbage`, `test_ws_server_delay_is_honoured_in_full_and_only_event_data_is_healthy`, `test_http_get_raw_short_encoded_body_is_incomplete` |
| P5 pair census | pair_compare.py rewritten: exact canonical event identities with multiplicities; categories price_change (dictionaries and entries), last_trade_price, best_bid_ask, new_market, other, book (subscription snapshot / other) and ambiguous excess; only unambiguous price_change + last_trade_price are claimed; gaps from the earliest disconnect/forced-close marker to the next epoch's first payload (first book separately), unknown ends marked; partial edges and complete nominal windows separate; deterministic examples | `test_pair_compare_claims_only_unambiguous_changes_and_keeps_the_full_gap`; regenerated reports below |
| P6 cadence | G6 checks the cadence per epoch (R3 row above; HB_TOL_S = 1.0 s declared) | `test_g6_checks_heartbeat_cadence_not_only_counts` (the saved burst-at-start example fails the whole gate); real smokes below |
| H1-H5 handover | AWS_HANDOVER_PHASE_A.md rewritten as pinned step scripts with executable guards; `rv4_tools health` monitors the operator-authorized baseline (`--expect-inactive/--expect-active/--expect-pid`) and ends with the private run (`--until-done`, on SubState); `unit-info` fails closed | `test_health_monitors_the_stopped_recorder_baseline_and_live_processes`, `test_health_watch_ends_with_the_private_unit`, `test_unit_running_reads_substate_not_activestate`, `test_unit_info_fails_closed`; guard dry run below |
| Ruling 3 (invalid TEXT) | the recorded qualification: G6 reports `receive_policy_events` per PM feed and adds a qualification line when any occur; the replay excludes every book of that connection epoch from an undecodable or unparseable message until the next snapshot (raw_replay.py, analyse_capture.py) | `test_an_undecodable_or_unparseable_message_excludes_its_epoch_until_a_snapshot` |
| Ruling 6 (A6e) | the harness reports `periodic_fsyncs` next to `chunks_finalised_by_stream` (raw_capture.py status, latency_harness.py); the box matrix uses the production throttle/depth, 64 MB chunks and a 60 s fsync | box evidence (A6e) |
| Ruling 7 (scanner) | `rv4_tools scan` streams contents above 16 MiB line by line (tar members and nested tars too); a multi-line JSON document above that size or a line above 16 MiB is a scan error; corrupt deflate data (zlib.error) is a scan error, not a crash | selftest-scan streamed cases; `test_scanner_streams_large_tar_members_and_nested_tars`; v6smoke2: peak 1,091 → 44 MB, identical result; differential old vs new scanner on v6smoke1 with three public tokens: identical per-file hits (21, 4, 18 of 49), codes and errors |
| T1 / M1 (dated metadata) | the registry keeps `protocol_observations` (source, time, body hash, fields) and builds `protocol` from each source's latest observation (`as_of`), so a field a later body omits is unknown, not carried forward (ref_meta_outcome.py) | `test_drop_plan_parsing_and_registry` (itode omitted later → absent, both observations dated) |
| E1-E3 | literal replacements: findings 4 and 5 above; ONBOX_ACCEPTANCE_V4.md baseline sentence | — |
| E4-E7 | literal replacements in the handover (A8 comment; the three select-session guards) | — |
| D1 sync | not invoked in Phase A, not approved; finding 10 corrected; `--prune` unused | — |

Measured on the final rev6b build (workstation, indicative only; the box run is the evidence):

- **Latency (P3 acceptance), rev6 settings repeated (120 s, 1,316 msg/s + 400-message bursts every 5 s, fsync 60 s,
  256 MB chunks).** Send→callback p50/p95/p99/max in ms, rev6 run (finding 6) → rev6b run (pins recorder c3b3f31d,
  raw_capture 106b0b7e, latency_harness bd0c4a90): library 0.35/32/154/204 → 1.17/74/196/319; codec 0.08/9.5/58/73 →
  0.18/20/82/126; codec 2x 0.22/0.8/50/90 → 0.40/37/109/189; two connections, primary 0.15/21/99/120 →
  0.16/23/115/164 (backup 0.28/16/86/158); slow-legacy fixture 0.08/10/55/72 → 0.11/13/71/116. Every configuration:
  all ids received (157,920 per connection at 1x, 315,840 at 2x), 0 missing, 0 duplicated, sink clean, 2 periodic
  fsyncs, max writer queue age 0.05-0.13 s. The whole rev6b run is slower, the unchanged library baseline included
  (p50 ×3.3): the workstation carried interactive desktop load (≈ 38 % CPU when sampled at the end), so only the
  within-run comparison counts — the opcode-preserving codec path stays below the library path at every percentile
  (p50 ×6.5, p99 ×2.4 lower). Indicative only; the box matrix (A6e) is the evidence.
- **Same-smoke re-analysis with the rev6b analyser** (unchanged captures, public profile; originals kept; outputs
  `analysis_rev6b.json`). v6smoke1 (peak 4.4 GB, 498 s): G1, G2, G4, G5, G7, G8 PASS as before; G3 FAIL as before
  (recorded by an older build); G6 FAIL as before (that build's `all` drop did not reopen two feeds); G10 PASS → FAIL:
  0 mismatches, 0 identity failures, schedule 348 expected slots with 0 missing, but the two series of the last
  market have no recorded scheduling end (that build did not write one at shutdown), and the rev6b verifier refuses
  to derive their denominator (fail closed). The windowed invalid-evidence rule (P2c) moved 2 polls per connection
  from loss_or_exclusion to compatible (pm 410 → 412, pmb 414 → 416). v6smoke2 (peak 7.0 GB, 511 s): G1, G2, G4-G8
  PASS; G3 PASS → FAIL (the current pins differ from the recording build, as they must); G10 FAIL as before (the 4
  finding-8 mismatches, the 0.883 coverage shortfall) plus the same missing scheduling ends; schedule 320 slots, 0
  missing. Heartbeat cadence (P6) on every PM and PMB epoch of both smokes: first PING 5.00-5.09 s after the open,
  largest gap 10.05-10.09 s, tail ≤ 9.97 s, PING = PONG in every epoch, no censored end — all inside the declared
  1.0 s tolerance. Receive-policy events: none in either capture.
- **Live smoke on the final build (v6bsmoke, 2026-10-09 16:13-16:20 UTC, 420 s, `--pm-backup`, drops pm 120 s /
  pmb 240 s / all 330 s).** Exit 0, session clean, no cleanup errors, empty stderr; G1-G7 PASS (G3 on the final pins),
  G8 NA (nothing due in 7 minutes), G9 NA (no credentials); every forced drop recovered; heartbeat cadence ok in all
  8 epochs (first PING 5.00-5.06 s, max gap ≤ 10.094 s); no receive-policy events; REST ledger 80 attempts, all
  completed, closed; schedule 72 expected slots, 0 missing, and every series has its recorded scheduling end (the
  rev6b shutdown path). G10 FAIL: 4 comparable mismatches — polls 15/16, both assets of btc-updown-15m-1791562500, on
  both connections, REST ts 1791562442004 (16:14:02.004 UTC), the two connections' states agree with each other and
  each REST book equals the WS state 1 ms after the REST ts (`diagnostic_equal_at_later_ts` on all 4). This is the
  finding-8 pattern again; in both captures where it occurred it fell at hh:m4:02.00x UTC, exactly 58.0 s before the
  window start of the market concerned (prefetched, not yet open). Strict G10 is kept, nothing widened; the box
  smoke may fail G10 the same way. Analyser peak 6.7 GB.
- **Pilot re-census (P5), same pinned captures.** v6smoke1: matched 667,968; primary-only 80 (70 price_change, 10
  book); backup-only 2,088 = 1,993 price_change, 7 last_trade_price, 64 best_bid_ask, 4 new_market, 20 book
  (identical to Astra's independent census). Claimed (unambiguous price_change + last_trade_price): 736 inside
  primary gaps (1.047 s of gap inside the overlap), 1,088 outside, 176 at start/stop edges [revision 6b's "both
  complete nominal windows: 736 inside, 1,088 outside" were whole-capture totals of fully covered markets, and an
  `error` record could start a gap; both definitions are corrected and the numbers reissued in revision 6c below].
  Market 1791540000 (the E1 recompute): 461 inside (460 price_change, 1
  last_trade_price), 612 outside (608, 4). v6smoke2: matched 921,673; primary-only 11 (7 price_change, 4 book);
  claimed 37 inside primary gaps, 0 outside, 110 at edges; storage pm 80.4 MB gz / 893 MB raw, pmb 80.2 / 895 MB.
  Stable trade identities (QMS #104 (d)): last_trade_price payloads carry market, asset_id, price, size, side,
  timestamp, fee_rate_bps and transaction_hash. v6smoke1: primary 1,965, backup 1,972; 7 backup-only by exact payload,
  0 primary-only, and none of the 7 shares the stable key (market, asset_id, price, size, side, timestamp) with any
  primary notification — they are trades the primary did not deliver in any form, not re-encodings. v6smoke2: 1,875
  on both, 0 backup-only.
- **Memory on the box's jobs:** secret scan 44 MB (above), test suite 71 MB, latency harness at 2x 66 MB (server
  process included), loads 60-139 MB; the box (t3.small, 1.86 GiB, MemAvailable 1,050 MB on 2026-10-09) gives
  MEMMAX ≈ 550 MB (handover A1) [≈ 450 MB under the revision-6c reserve, below].
- **Handover guard dry run (H2 acceptance).** Workstation, Git Bash: the step scripts are extracted from the handover
  with A0's own regex; only path roots are rewritten; sudo/systemd-run/systemctl/chown are shims (no sandbox, no
  systemd, monitors simulated healthy, --wait units in the foreground); sha256sum, tar, the inventory and extraction
  code, make_v4, select-session and the scanner run for real. 13 cases: A0 with the real archive → exit 0, 20
  members, 16 pins, 43 edits, 16 step scripts written; A0 with a wrong pin, a missing pin, a duplicated member, a
  symlink member, or an existing target → STOP before anything is extracted; A0 with a tampered package file (archive
  pin and inventory valid) → extracted, STOP at the pin check, make_v4 never runs; A7 with no smoke session or two
  canary sessions → STOP before any hash or scan; A7 with the dummy canary value planted in a capture's stderr → the
  canary scan exits 1 (FAIL_HIT, path only), STOP, export blocked; A7 clean → exit 0, 4 hash manifests, both scans
  PASS; A9 with the canary value planted in an evidence file → both archive scans run, STOP, no ownership change, no
  hash file, no path file; A9 clean → exit 0 with the archive, its hash and all scan/exit files. No box step contains
  a deletion command. Not covered: real systemd behaviour and the SSH workstation blocks (W0/W7/W9). [QMS #104r2 F3:
  these A7/A9 clean cases used an EMPTY step-script directory; with the real extracted scripts the canary scan hit the
  seed values in A6canary.sh, so the clean result did not hold. Superseded by the revision-6c dry run below.]

## Revision 6c: QMS #104r2 repairs

Astra's #104r2 verdict was REVISE for the package and the handover, with five bounded blockers (F1-F5) and one
non-blocking fidelity item (N1). Accepted there: the P1-P4 and P6 repairs, the memory budget (with an aggregate reserve
and on-box verification), the replay rule for undecodable/unparseable messages, the streamed scanner within its
documented limits, and inclusive scheduling-end accounting. 108 tests pass. Original reports are kept; the corrected
pair reports are new files (`pair_rev6c.json`).

| #104r2 item | Repair (file) | Regression / evidence |
|---|---|---|
| F1 latest metadata | the version catalogue stays deduplicated (`metadata_versions`, literal E1), but every identity-valid response now updates `protocol_observations`: a repeat of a source's current body extends its run (`last_wall`, `count`), any other body — a return to an earlier version included — starts a new run; `protocol` is built from each source's latest run, `as_of` = its last observation (ref_meta_outcome.py) | `test_drop_plan_parsing_and_registry`: A(v1, itode)@1, B(v2, no itode)@2, A@3 → v1, itode, as_of 3; repeated A@4 → as_of 4; catalogue 2 versions. Rebuilt from the live smoke's pinned meta records (v6bsmoke): the second market's sources end at 1791562803.187922 / 1791562803.7826374 (the latest valid responses; the capture's registry had the first-response times 1791562415.0992203 / 1791562415.688768); the first market is unchanged |
| F2 pair timing / windows | a recorded primary gap needs explicit disconnect evidence — forced-drop marker, `close` or `reconnect_plan`; an `error` diagnostic is not (literal E5); locations renamed `in_recorded_primary_gap` / `outside_recorded_primary_gap` / `at_start_stop_edge`, and "outside" no longer claims the primary was connected or complete; `totals` are whole market captures (prefetch and linger included); new `nominal_window_totals` count only events received inside [window_ts, end_ts) of windows both connections covered, with recorded-gap time inside the window, and those markets' prefetch/linger events separately; window membership uses each envelope's own receive wall time `t` (pair_compare.py) | `test_pair_compare_gaps_need_disconnect_evidence_and_windows_use_receive_time`: error at 2, data at 5 and 8, close at 10, next payload at 11 → recorded gap [10, 11]; a backup-only event at 950 is prefetch, not in [1000, 1900). Astra's `remaining2/` fixtures through pair_compare.py: nonclosing_error → gap [10, 11], the t=6 event outside a recorded gap; nominal_window → the t=950 event is prefetch, window totals 0 |
| F3 canary seeds | the public dummy canary values live only in the pinned `rv4_tools.py` (`CANARY_ENV`); `rv4_tools.py canary-env --target FILE` writes them as a new mode-600 EnvironmentFile (identical file accepted, different file refused, counts/lengths printed); A6canary uses it on the box, W7 uses it on the workstation with the new `analyse_capture.py --g9-env-file FILE` (values read in-process); no step script, step log or archive contains the seeds, so the dummy-canary scan covers all runtime evidence with no exception | dry run below: the real A0-extracted tree with step logs passes both scans; a dummy value planted in a step log or in a raw payload blocks export; an altered seed in the package stops A0 at the pin check |
| F4 runner / prerequisites | `run_step` claims a step atomically on the box (`mkdir NAME.claim`) before launching it; every box step enforces its prerequisites at its first line (`need` = exited 0, `after` = finished and no private `rv4-*` unit other than a monitor still running); A7 additionally verifies that every capture unit has ended; W7 and W9 begin with the literal E3/E4 guards (`set -u -o pipefail`; the box must report A7 / A9 exit 0) | dry run below: no capture transfer with A7 missing, running or failed; no archive transfer with A9 failed; three concurrent starts and one later start launch the step once |
| F5 completion evidence | A6kill: `cgroup_drained` reads the kernel's recursive `populated 0` from `cgroup.events` of the validated private cgroup (captured while the unit runs); a removed cgroup counts only for a unit verified dead; uncertainty runs into the timeout. `rv4_tools.py`: `_unit_running` returns None for a failed or incomplete query; `health --until-done` keeps watching through query errors and ends INCONCLUSIVE (exit 2) unless the end is positively established; the stopped-recorder baseline accepts only `inactive`. A9: monitors write into the export directory, the running step's log/claim are excluded, a checksum inventory of the archived tree before and after `tar` must match. Every wait-mode job's systemd summary is checked; a missing one is listed as unproven | `test_unit_running_reads_substate_not_activestate` (failed queries → None), `test_health_never_turns_a_failed_unit_query_into_a_finished_run`, baseline test extended; dry run below: populated 0 → drained; populated 1 (a child left) → timeout STOP; removed + dead → drained; removed + still running → STOP; wrong cgroup path → STOP; A9 archive without monitor files, inventory unchanged |
| N1 | the healthy-reconnect clock starts only on a parsed PM event (a dict with `event_type`), not a substring; a non-429 4xx ends without retry even with an incomplete body (literal E2; the incompleteness is still counted) (make_v4.py, book_poller.py) | `not JSON "event_type"` leaves the clock unset; a 403 with an incomplete body is `completed_unavailable` after one request |
| (c) memory | MEMMAX = MemAvailable − 600 MB (the 300 MB monitor floor + the monitor unit's 64 MB cap + the lock probe's 128 MB cap + 108 MB drift), capped at 2 GB, STOP below 400 MB; `mon_start` re-measures before every heavy job (MemAvailable ≥ MEMMAX + 492 MB); A4 verifies the memory controller and the effective `memory.max` / `memory.swap.max` of a sandboxed unit; the disk check is byte-based | dry run below: a shrunk MemAvailable stops A7 before its scans |
| (d) wording | only invalid UTF-8 TEXT forces a reconnect; other unparseable messages invalidate the derived books only (raw_replay.py docstring) | — |

Reissued same-data pair reports under the corrected definitions (`pair_rev6c.json`; same pinned captures, no new
selection). v6smoke1: matched 667,968; claimed over the whole market captures 736 in recorded primary gaps, 1,088
outside a recorded gap, 176 at start/stop edges (1.047 s of recorded gap inside the overlap); `nominal_window_totals`
over the 2 windows both connections covered: 736 in recorded gaps, 1,088 outside, 0 edge, 1.040 s of recorded gap
inside those windows; their prefetch/linger: none (the 176 edge events belong to the two partially covered markets).
Market 1791540000: 461 / 612 inside its window. v6smoke2: matched 921,673; captures 37 / 0 / 110; windows (2) 37 / 0
/ 0 with 0.560 s of recorded gap. v6bsmoke (7 minutes): no window covered by both; captures 87 / 4 / 310. The
counts equal the revision-6b ones: the recorded-gap totals are unchanged (1,047 and 563 ms), so dropping `error` as
gap evidence moved no gap boundary in these captures, and no claimed event of a covered market fell outside its
window; the definitions, not these numbers, were wrong.

Handover guard dry run (QMS #104r2 acceptance; workstation, Git Bash): step scripts extracted with A0's own regex,
path roots rewritten; sudo, systemd-run, systemctl, chown, ssh, scp and setsid are shims (ssh runs the remote command
locally and logs transfers); sha256sum, tar, mkdir, the inventory/extraction code, make_v4, select-session,
canary-env and the scanner run for real; the A7/A9 trees contain the 16 step scripts from the real A0 extraction of
the pinned handover plus step logs. 32 cases. A0 (8): the real archive → exit 0, 16 pins, 43 edits, 16 step scripts,
A0.exit 0; a wrong or missing pin, a duplicated or symlink member, an existing target → STOP before extraction; a
tampered SPEC or an altered canary seed in rv4_tools.py (archive pin and inventory valid) → STOP at the pin check,
make_v4 never runs. A7 (9): the full clean tree → both scans PASS (64 / 71 files); a dummy leak in A6canary.log or
in a raw pilot payload → canary scan FAIL_HIT naming that file, export blocked; no smoke session, two canary
sessions, a capture unit still running, any other private unit still running, an unfinished prerequisite step, or
shrunk memory headroom → STOP before any scan. A9 (3): clean → archive with the 16 step scripts and no monitor file, unchanged source inventory, hash and
paths published; a dummy value planted in the evidence → archive scans run, STOP, no chown, no hash; A7 failed →
STOP before anything. W7/W9 (6): A7 missing, running or failed → no capture transfer; A7 ok → transfer called; A9
failed → no archive transfer; A9 ok → transfer called. run_step (1): three concurrent starts plus one after
completion → one launch, the late start refused. cgroup_drained (5): populated 0 → drained; populated 1 → timeout
STOP; removed + unit dead → drained; removed + unit still running → timeout STOP; wrong cgroup path → STOP. Not covered: real systemd/cgroup behaviour, the sandbox, and the real
network transfer, which only the box run shows.

## Revision 6f: memory lifetime fixes (QMS #108 A; built directly, focused review afterwards)

Production (session 1791637022_2d18ab6e, 2026-10-10) showed the recorder's anonymous memory growing from 26 to
145 MB in about 4 hours. The rate was about 30 MB/h, slowing to about 19 MB/h. Astra's #108 ranked the candidates
in the source. This revision fixes the two narrow ones Astra cleared for building directly, and changes no
schema, accounting or durability rule. Only the poller status gains two diagnostic fields; see the second row.

| Item | Change | Evidence |
|---|---|---|
| Poller retention (candidate 1) | `book_poller.BookPoller` kept every reaped market's record, its series, and its references to the WS connection objects (with their book state) for the life of the process. `_retire_finished()` now runs at the end of every scheduler tick. It releases a market only when (a) it was unregistered, (b) no logical poll of it is open (queued or in flight), (c) no trigger of it is pending, `window_end` included, and (d) none of its attached connections reports a running thread (`alive_threads()`); an error in that check keeps the market. A released id stays in `_retired_cids`, so a re-registration is ignored exactly as before. Only memory is released: no record is added, removed or changed. | `test_poller_releases_finished_markets_only_when_nothing_can_still_use_them`: 24 markets; nothing released before unregister or while threads run; all 24 released afterwards; re-register ignored; 48 `series_end` records unchanged; the ledger closes. `test_poller_keeps_a_market_with_an_open_poll_or_a_pending_window_end`. Both fail on revision 6e and pass here. |
| Poller status | `status()` adds `markets_held` and `markets_released`. These are diagnostic fields in the ctrl heartbeat's `book_poller` object; no consumer reads them as a gate. | Seen in the heartbeat. |
| Chunk hash (candidate 3) | `RawSink._finalise` computed `gz_sha256` from `gz.read_bytes()`, holding a whole compressed chunk in memory. It now reads 1 MB blocks. The digest is identical. | `test_finalised_chunk_gz_sha256_is_the_file_digest` (passes on both revisions: the digest must not change). |

Not in this revision: the durability trackers, registry history and outcome entries (candidates 2, 4 and 5). They
are deliberate state, and the read-only on-box diagnosis (`production/memdiag.py`) should show whether any of them
grows. 111 tests pass (108 + 3).

## Not in this build

- A full-depth derived row per delta; an all-market chain ingestion service; FIFO, cancel or replace classifiers;
  ETH, SOL or XRP cohorts; any order, shadow-order or credential workflow.
- Chain trade backfill (QMS #103 T2): a separate, resumable post-capture job keyed to the market registry; spot L2
  (S1); a permanent second PM connection (R1: only if the pilot shows a real gain).
- Raw trade-API pages: the existing sidecar stays isolated and unchanged.

## Task-16 separation

- Development capture starts once acceptance passes.
- Forward enrolment starts at a future UTC window boundary, which the operator fixes after the task-16
  preregistration is locked.
- Forward data goes to a separate namespace (`--raw-namespace forward`) with immutable closed-file manifests, a recorded future enrollment boundary after preregistration, controlled research access and an access log. A namespace flag alone neither locks the study nor seals data against inspection. Required source qualification and predeclared health/exclusion rules precede enrollment; development capture is never relabelled as forward evidence.
