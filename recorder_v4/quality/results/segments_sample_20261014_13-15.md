# Part 1 (validated book segments) — the 2-hour sample, revision for QMS #113

**Input.**
- Production session `1791733632_b24e1484`, all streams, chunk hours 2026-10-14 13 and 14 UTC: 32 chunks, the #111
  audit sample.
- Registry: the Drive state snapshot of 2026-10-15 (`market_registry.json`, sha256 `e90e12bb…4c92`).
- G10 evidence: `g10_bound.py` on the same view (sha256 `8a49a600…383c`). Its binding matches all 32 chunks (gz and
  manifest sha256), book_verify.py and SHA256SUMS.

**Command.**
```
python g10_bound.py ../package VIEW/session_1791733632_b24e1484 g10_bound.json
python segments.py ../package VIEW/session_1791733632_b24e1484 market_registry.json OUT --g10-evidence g10_bound.json
```

**Inventory and view.**
- All 7 required streams are present for both hours, with contiguous parts. No orphan or unresolved artifact. Every
  chunk matched its manifest and the session's envelope prefix, and no global ordinal appears twice.
- Covered range: ordinals 128,968,195–135,365,522, receive time 13:00:32.8–14:46:32.6 UTC.
- No loss inside it: no declared loss record and no undeclared ordinal gap.
- Checked against the pinned `raw_replay.loss_intervals` on the same view. Its only interval is the leading gap
  1–128,932,801 (everything before the sample). Restricted to the covered range, it equals the clipped rule: both
  are empty.
- The sampled wall-to-monotonic offset spread was 512 µs; this is not an established error bound for window edges.
  No clock step or reversal was flagged (6,979 samples).
- 6 windows (13:15 to 14:30) are fully inside the view and all 6 qualify. The 14:45 window is not inside, so both
  of its legs are unknown for their nominal 900 s.
- Each qualified window-asset's own poll ledger closes: 70–71 polls, all `completed` with a complete 200 behind
  each, consistent attempts and identities, every periodic slot owned by a closed poll, no refused slot, no dropped
  trigger and no unattributable book-stream record.
- Only the bound G10 evidence quarantines; no other evidence was supplied.

**Exposure, the 6 qualified windows × 2 legs.** Nominal cohort 10,800 s; mapped elapsed 10,800.000 s (each window
within 1 µs of 900 s).

| | seconds | share |
|---|---|---|
| admitted | 8,575.5 | 79.4% |
| quarantined (14:15 window, both legs, R3) | 1,729.4 | 16.0% |
| excluded | 494.0 | 4.6% |
| unknown (no connection) | 1.0 | 0.01% |

- The 1.0 s unknown is summed asset-book exposure: two assets × two connection gaps (0.36 s and 0.16 s). It is not
  1.0 s of unique connection downtime.
- Without the quarantined window, 95.3% is admitted.
- Excluded time is mostly `venue_best_disagrees` (5–53 s per window).
- After the 13:45 window's reconnect, 39 s passed before a trusted snapshot (`before_first_valid`).
- Every leg closes exactly to its mapped elapsed time in integer nanoseconds.
- No loss and no overlapping epoch occurred here, so the loss-onset and epoch-supersession rules (B2, B3) do not
  change these numbers. They are exercised by the synthetic fixtures.

**Segments.** 15,031 in total.
- Ends: 13,666 snapshot rebases, 989 `venue_best_disagrees`, 354 `crossed_rebuilt_book`, 18 epoch ends and
  4 end-of-view.
- Median length 0.29 s; p95 4.0 s; max 75 s. In-stream `book` snapshots arrive about every 1.5 s per asset, and R2
  splits on each one.
- No invariant violation was found at the 209 sampled checks.

**Full-depth evidence at rebases.**
- 13,632 of 13,666 in-stream snapshots (99.75%) equal the rebuilt book at every price level, not only at the best
  bid/ask. 34 changed 1–9 levels.
- Derived stretches join adjacent segments only across such rebases: median 4.6 s, p95 42 s, max 142 s.
- Auxiliary evidence only. A depth-confirming rebase does not prove the intervening states or complete order flow.
  It does not change admission and does not narrow the quarantine.

**The 14:15 REST mismatch (polls 40113/40114).**
- G10 compared the REST book (venue time 14:15:01.129) with the WS state at ordinal 133,376,989, selected by the same
  venue timestamp. That state lies inside a segment received 14:15:00.822–14:15:02.436 (ordinals
  133,376,733–133,377,452; 273 change events). Both ends are in-stream snapshots that equal the rebuilt book at every
  level. (Receive times and venue times are different clocks.)
- Price changes set absolute level sizes, so agreement at both ends does not prove the intermediate states.
- No cause is claimed (R8), and the whole asset-epoch stays quarantined (R3).

**Run time.** About 5 minutes for these 2 weekday hours (roughly 1 hour per UTC day), plus about 9.5 minutes for
G10.
- Chunk input is streamed; ordinal runs, replay history and segments are retained, so this sample does not establish
  constant memory use or day-scale peak memory.
- book_verify (G10) loads its whole view into memory, so a day needs several G10 views, each window fully inside
  one of them.

**Outputs.** `OUT.json` (inputs with hashes, inventory, clock, view, losses, epochs, per-window legs, qualification,
totals, status) and `OUT.segments.jsonl.gz` (one segment per line with its stretch; gzip written without a time
stamp). Segment file sha256 `f5e2902061af41ba3d7fd04029ee4915a4b9c1fe12a518d171392d305e09f81b`.
