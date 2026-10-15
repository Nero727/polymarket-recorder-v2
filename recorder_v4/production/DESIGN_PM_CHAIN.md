# Polymarket trade completeness against the chain — recorder v4 (part 2), revision 2 (QMS #122 R1–R5, #122r1 R2–R4)

**Purpose.** Every hour, for one sampled 15-minute window, measure whether the recorder's Polymarket capture delivered
a notification for every `OrdersMatched` settlement of the window's two tokens by the V2 exchange in the window's core.
This is **sampled core-window OrdersMatched coverage**, not a census of every Polymarket trade, window or hour. The
method follows the study's certified completeness check (QMS #96–#98): two independent enumerations, linkage by
(transaction, token) only, factual labels. It runs on the box while the window's raw chunks are still local.

## Units
- **Chain group:** one `OrdersMatched` event (topic0 `0x174b3811690657c217184f89418266767c87e4805d09680c39fc9c031c0cab7c`)
  emitted by the V2 exchange `0xe111180000d2663c0091e4f400237545b87b996b` whose tokenId (data word 1) is one of the
  window's two tokens. Side = word 0 (0 BUY, 1 SELL); shares = word 3 (BUY) or word 2 (SELL). Zero-share and malformed
  events are counted separately, never as groups. Identity: (block hash, tx hash, log index).
- **Tokens (R5):** from the main recorder's market registry entry of the window; the window is INCONCLUSIVE
  (`no_tokens`) unless the entry exists with exactly two distinct token ids (UP, DN).
- **Notification:** a `last_trade_price` event (all its fields: asset_id, transaction_hash, side, size, price,
  timestamp, fee_rate_bps, market) in the main `pm` stream (namespace dev) or the backup `pmb` stream (namespace second).
- **Receptions (R2):** every received `last_trade_price` event with receive time t in [wts−120, W] (below) qualifies;
  later receptions are ignored before anything else, and each notification keeps its earliest qualifying receive time.
- **Deduplication (R3):** within one stream, qualifying events whose full field set is identical are one notification
  (the number of receptions is kept); across streams the union is formed by the same full-field identity, each
  notification keeping its provenance (main, backup, both). Never by (tx, token) alone. Notification counts are
  observations only; coverage is never decided from them where it is not certain (next item).
- **Linkage and coverage (R3, R4)** only by (transaction hash, token). A bucket has c chain groups (all `OrdersMatched`
  of the V2 exchange for that token in that transaction) and n deduplicated notifications. Coverage is decided only
  where it is logically certain:
  - n = 0 → MISSING_CERTAIN: no notification of this token in this transaction exists as of W, so none of its c
    groups was notified (receipt confirmation below);
  - c = 1 and n ≥ 1 → COVERED: the transaction holds exactly one V2 settlement of this token, so every notification
    naming this transaction and token is about it; n > 1 is reported as an observation (variants or duplicates), it
    does not change coverage;
  - c ≥ 2 and n ≥ 1 → UNDECIDED: which groups the n notifications describe cannot be established without side, size
    or price, which the method does not use for presence; n < c, n = c, n > c are reported as counts only.
  Reverse: notifications whose bucket has no chain group → WS_ONLY. Main, backup and union are linked separately.
- **Core:** groups whose block time lies in [wts+10, wts+890). Boundary groups are reported, not counted.

## Pull (R1)
- Blocks: [wts−120, wts+1020] bracketed by header timestamps (binary search; headers cached per run); the range must lie
  wholly below both providers' `finalized` head, else NOT_READY.
- Two independent enumerations of `eth_getLogs` {address: exchange, topics: [OrdersMatched]} over that range:
  provider A (polygon.drpc.org) and provider B (polygon-bor-rpc.publicnode.com, fallback polygon.gateway.tenderly.co),
  chunks of ≤ 100 blocks. A failed chunk is split and retried, never read as empty; a response at or above the
  suspicious cap (10,000 logs) is split; a single block that cannot be enumerated completely, a `removed` log, or a
  missing chunk makes that enumeration incomplete. The canonical log identity sets of A and B must be equal (full
  normalized log: address, block hash, block number, tx hash, tx index, log index, topics, data); otherwise
  INCONCLUSIVE (`enumerations_differ`, both sets kept).
- Receipts: for every MISSING_CERTAIN bucket, the transaction receipt from provider B (status 1 and the same logs)
  corroborates the settlement; an unresolved receipt is retried, then the bucket stays unresolved. Receipts prove
  settlements, not notification identity.

## Capture watermark (R2)
- The recorded side is read from every final `pm` and `pmb` chunk whose receive span overlaps [wts−120, W], where the
  watermark W = window end + 1,800 s, and inside them only receptions with receive time in [wts−120, W] count
  (notifications later than 30 min after the window are not credited, even when a chunk crossing W holds them). The
  check of a window runs only when every chunk up to W is final (no open `.part` overlapping [wts−120, W]), else
  NOT_READY. Absences are therefore stated "as of W".

## Outcomes (R4) and retention (R5)
Per source (main, backup, union), over the core buckets:
- COMPLETE: both enumerations equal, tokens valid, inputs available, ≥ 1 core group, and every core bucket COVERED.
- MISSING: the same preconditions and ≥ 1 core bucket MISSING_CERTAIN whose receipt shows status 1 and the group's
  log; stated with the number of such buckets and groups (other buckets may be UNDECIDED).
- INCONCLUSIVE (reasons listed): enumerations differ or incomplete, receipts unresolved after retries, no core group
  (empty denominator), no valid tokens, inputs unavailable, or any core bucket UNDECIDED with no MISSING_CERTAIN
  bucket. The report always gives the numbers of COVERED, MISSING_CERTAIN and UNDECIDED buckets and groups, so the
  decided share of the core is visible.
- NOT_READY (retry next run): chain range not finalized, capture not final up to W, transient RPC failure. Retries stop
  20 h after the window's end (before the 24 h prune of local chunks); the window is then INCONCLUSIVE
  (`inputs_expired`). Any required chunk missing locally = INCONCLUSIVE (`inputs_unavailable`), never success or loss.

## Output and operation
- Per window `pm_chain_<wts>.json` (outcome per main/backup/union with reasons; per bucket: tx, token, leg, c, n per
  source, status, block times, sides, shares, receipt status; WS_ONLY; boundary and zero-share counts; enumeration
  summaries of A and B) plus every raw RPC response `pm_chain_<wts>_rpc.jsonl.gz`; written once (temporary file, fsync,
  hard link); a state file (cursor `next` hour, pending NOT_READY windows with first-attempt time) replaced
  atomically — the bin_continuity v2 pattern (QMS #118r2).
- Window selection: hourly at :40, one of the four windows that ended in the previous hour, by the rank of
  sha256(window_ts) (deterministic, label-blind); `--all` checks all four.
- Cron (ubuntu) in a scope (MemoryMax 250M, CPUQuota 50 %, nice 19); results copied to Drive "Recorder v4
  quality/pm_chain"; read-only on the raw tree; exit 0 only for COMPLETE (main or union).
- Cost: 2 × ~6 log chunks + ~25 header calls + receipts per window; about 1,000 RPC calls a day.

## Question for Astra (#122r2)
Do R2, R3 and R4 close? Approve this revision for building, or name what would still make a missing trade
invisible or a present one counted missing.
