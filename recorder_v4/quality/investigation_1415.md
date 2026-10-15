# The G10 mismatch episode at 2026-10-14 14:15:01.129 UTC — first look

**Source.** Production sample Oct 14 13:00–15:00 UTC, all streams. Polls 40113/40114 are one complementary-token
pair of the 14:15 market. The REST requests went out at 14:15:01.214 and the responses arrived at 14:15:01.263 and
14:15:01.320. Each REST book has 39–41 levels per side.

**Scripts** (scratchpad copies to be moved into `quality/` with the build):
- `episode_1415.py` compares each REST book with every WS-rebuilt state of the asset from 30 s before to 10 s
  after the REST timestamp, using `book_verify`'s exact Decimal level comparison.
- `delay_1415.py` measures the receive delay `t - venue_ts` per PM message, grouped by receive second and by venue
  second.

**Findings** (facts only; no cause is established):
1. **Book state at the REST time.** The WS book in force at the REST timestamp (received 14:15:01.030) differs
   from the REST book at 33 levels per asset (book_verify: 32). Both assets behave identically, as complementary
   books do.
2. **Closest WS state.** It comes 1.24–1.25 s later (received 14:15:02.373), with 7 levels still different. No WS
   state in [-30 s, +10 s] equals the REST book exactly. In that range 7 WS states were marked invalid (exclusions
   between 14:14:52.177 and 14:15:08.963).
3. **Sparse venue timestamps in the captured stream at the window start.** Counts are timestamped event
   dictionaries pooled over all PM feeds, not wire frames of the affected market:

   | Venue second | Messages | Median delay | Max delay |
   |---|---|---|---|
   | 14:14:59 | 93 | 10 ms | 19 ms |
   | 14:15:00 | 750 | 24 ms | 186 ms |
   | 14:15:01 | 5 | — | — |
   | 14:15:02 | 795 | 102 ms | 309 ms |
   | 14:15:03 | 297 | — | — |
   | 14:15:04 | 0 | — | — |
   | 14:15:05 | 478 | — | — |

   An earlier run grouped by receive second and showed a similar pattern. That output was not kept: the committed
   script prints only venue-second grouping.
4. **Normal receive delay** in the surrounding minutes is about 10 ms (median). During the bursts at 14:15:00 and
   14:15:02 (750–800 event dictionaries per second) it rises to 0.1–0.3 s.

**Reading** (corrected per QMS #112 R8):
- The captured stream has sparse venue timestamps at this window start, and the REST book disagrees with the
  reconstructed WS book without explanation.
- Sparse timestamps among RECEIVED observations cannot distinguish publisher sparsity from observations that never
  reached the recorder. Neither a venue-side cause nor the exclusion of a local receive stall is established.
- The closest state never equals the REST book, so it is not shown that the later burst "published" the earlier
  REST state.
- No recorder loss is demonstrated. The strict G10 failure stays.
- **Method limits:**
  - `episode_1415.py` selects WS states by receive wall time around a REST venue timestamp; G10 selects
    same-venue-timestamp candidates. So 33 versus 32 levels compares different state selections.
  - Its observer omits changes skipped while a book is invalid, so "every WS state" is too broad, and the 7 invalid
    observations are not 7 exclusion intervals.
- Attributing a cause would need independent capture or venue evidence.
- **For research:** the affected asset-epoch is quarantined as a whole (QMS #112 R3). Window opens are the first
  stress case for the timing diagnostics.
