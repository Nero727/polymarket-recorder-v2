# Polymarket trade completeness against the chain — recorder v4 (part 2), design for QMS #122

**Purpose.** Every hour, check whether the recorder's Polymarket capture delivered every trade the exchange settled on
Polygon, for a sampled 15-minute window. The method is the study's certified completeness check (QMS #96–#98:
chain-originated, linkage by (transaction, token) only, factual labels); this is its ongoing, lighter form for v4,
run on the box while the window's raw chunks are still local (the nightly prune keeps 24 h).

## Units
- **Chain group:** one `OrdersMatched` event of the V2 exchange (emitter `0xe111180000d2663c0091e4f400237545b87b996b`,
  topic0 `0x174b3811…0cab7c`) whose tokenId (data word 1) is one of the window's two tokens (from the main recorder's
  market registry). Side = word 0 (0 BUY, 1 SELL); shares = word 3 (BUY) or word 2 (SELL); zero-share groups and
  malformed events are counted separately, never as trades.
- **Recorded notification:** a `last_trade_price` event (asset_id, transaction_hash, side, size, price, timestamp) in
  the main recorder's `pm` stream (namespace `dev`); the aux backup's `pmb` stream (namespace `second`) is linked
  separately, so the report gives main, backup and union.
- **Linkage** only by (transaction hash, token), never by side, size or price. Per (tx, token) bucket: 1 chain group
  and 1 notification = MATCHED (side and size agreement reported, not used); no notification = CHAIN_ONLY; any other
  count = AMBIGUOUS (counts reported). Reverse: notifications whose bucket has no chain group = WS_ONLY.
- **Core:** groups whose block time lies in [wts+10, wts+890) form the ratio; the rest is reported as boundary.

## Pull
- Window selection: each hour at :40, one of the four windows that ended in the previous hour, drawn by the rank of
  sha256(window_ts) (deterministic, label-blind); `--all` checks all four (for audits).
- Blocks: [wts−120, wts+1020] bracketed by header timestamps (binary search, headers cached per run).
- Logs: `eth_getLogs` {address: exchange, topics: [OrdersMatched]} in chunks of ≤ 100 blocks over public RPCs
  (polygon.drpc.org, polygon-bor-rpc.publicnode.com, polygon.gateway.tenderly.co, in that order as fallbacks). A
  failed chunk is split and retried and never read as empty; a chunk failing at every provider, a `removed` log, or a
  block range not wholly below the provider's `finalized` head makes the window NOT_READY (retried next run).
- Every CHAIN_ONLY group: the transaction receipt from a second provider must show status 1 and the same log
  (CONFIRMED_MISSING), else UNCONFIRMED. Every WS_ONLY notification: its receipt status is reported.
- Recorded side: the final chunks of `pm` (dev) and `pmb` (second) whose receive span overlaps [wts−120, wts+1140];
  an open `.part` in that span makes the window NOT_READY.

## Output and operation
- Per window `pm_chain_<wts>.json` (counts: chain groups in core, matched main / backup / union, CHAIN_ONLY with tx,
  log index, block time, side, shares, receipt status; AMBIGUOUS; WS_ONLY; boundary counts) plus every raw RPC
  response as `pm_chain_<wts>_rpc.jsonl.gz`; written once (hard link, never rewritten); a state file holds the
  cursor (`next` hour) and NOT_READY retries, replaced atomically — the bin_continuity v2 pattern (#118r2).
- Cron (ubuntu) hourly at :40 in a scope (MemoryMax 250M, CPUQuota 50 %, nice 19); results copied to Drive
  "Recorder v4 quality/pm_chain". Read-only on the raw tree. Exit 0 = no confirmed missing trade in the window.
- Cost: about 6 log chunks + ~25 header calls + receipts per window; one window per hour ≈ 800 RPC calls a day.
- Reported per window and in a running daily summary: ratio CHAIN_ONLY/core groups for main, backup and union; no
  materiality threshold.

## Question for Astra (#122)
Approve this design for building? Name anything that would make a missing trade invisible, or a present one counted
missing.
