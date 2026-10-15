# Part 1 (validated book segments) — first run on the 2-hour sample

**Input.** Production session `1791733632_b24e1484`, all streams, chunk hours 2026-10-14 13 and 14 UTC (60 chunks,
the #111 audit sample). Registry: the Drive state snapshot of 2026-10-15 (`market_registry.json`, sha256
`e90e12bb…4c92`). G10 evidence: the #111 `book_verify` run on the same view (sha256 `d7c01cc7…81a8`). Every chunk
matched its manifest (gz and raw sha256, line count, ordinal range, ordinals increasing).

**Command.**
```
python segments.py ../package VIEW/session_1791733632_b24e1484 market_registry.json OUT --g10-evidence g10_evidence.json
```

**View.** The range every stream covers: ordinals 128,968,195–135,365,522, receive time 13:00:32.8–14:46:32.6 UTC.
- No loss inside it: no declared loss record and no undeclared ordinal gap.
- Checked against the pinned `raw_replay.loss_intervals` on the same view. Its only interval is the leading gap
  1–128,932,801 (everything before the sample). Restricted to the covered range, it equals the streaming rule: both
  are empty.
- The wall-to-monotonic offset moved 512 µs over the view, which is the mapping error bound for window edges.
- 6 windows (13:15 to 14:30) are fully inside the view; the 14:45 window is not (all unknown).

**Exposure, 6 windows × 2 assets = 10,800 s:**

| | seconds | share |
|---|---|---|
| admitted | 8,575.5 | 79.4% |
| quarantined (14:15 window, both assets, R3) | 1,729.4 | 16.0% |
| excluded | 494.0 | 4.6% |
| unknown (two reconnect gaps of 0.36 s and 0.16 s) | 1.0 | 0.01% |

- Without the quarantined window, 95.3% of the time is admitted.
- Excluded time is mostly `venue_best_disagrees` (5–53 s per window).
- After the 13:45 window's reconnect, 39 s passed before a trusted snapshot (`before_first_valid`).
- Every asset-window closes exactly to its nominal length in integer nanoseconds.

**Segments.** 15,031 in total.
- Ends: 13,666 snapshot rebases, 989 `venue_best_disagrees`, 354 `crossed_rebuilt_book`, 18 epoch ends and
  4 end-of-view.
- Median length 0.29 s; p95 4.0 s; max 75 s. In-stream `book` snapshots arrive about every 1.5 s per asset, and R2
  splits on each one.
- No invariant violation in 209 checks: open segments always equal the replay's valid books of live epochs.

**Full-depth evidence at rebases.**
- 13,632 of 13,666 in-stream snapshots (99.75%) equal the rebuilt book at every price level, not only at the best
  bid/ask. 34 changed 1–9 levels.
- Joined across depth-confirming rebases, valid stretches have a median of 4.6 s, p95 42 s and max 142 s.
- This is auxiliary evidence. It does not change admission, and it does not narrow the quarantine.

**The 14:15 REST mismatch (polls 40113/40114).**
- G10 compared the REST book (venue time 14:15:01.129) with the WS state at ordinal 133,376,989, selected by the same
  venue timestamp. That state lies inside a segment received 14:15:00.822–14:15:02.436 (ordinals
  133,376,733–133,377,452; 273 change events). Both ends are in-stream snapshots that equal the rebuilt book at every
  level. (Receive times and venue times are different clocks.)
- Price changes set absolute level sizes, so agreement at both ends does not prove the intermediate states.
- No cause is claimed (R8), and the whole asset-epoch stays quarantined (R3).

**Run time.** About 5 minutes for these 2 weekday hours, so roughly 1 hour per UTC day. Memory stays flat: chunks
are streamed.

**Outputs.** `OUT.json` (inputs with hashes, view, losses, epochs, per-window exposure, totals) and
`OUT.segments.jsonl.gz` (one segment per line; gzip written without a time stamp, so the bytes are reproducible).
Two independent runs gave the same segment file (sha256 `7a6f5a4bd34cd445e807390f746a77a2dea7eb0f500c09ebab42ffe669faf2e4`)
and summaries equal apart from the output file name.
