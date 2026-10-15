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
3. **The venue's own timestamps show a publication gap at the window start:**

   | Venue second | Messages | Median delay | Max delay |
   |---|---|---|---|
   | 14:14:59 | 93 | 10 ms | 19 ms |
   | 14:15:00 | 750 | 24 ms | 186 ms |
   | 14:15:01 | 5 | — | — |
   | 14:15:02 | 795 | 102 ms | 309 ms |
   | 14:15:03 | 297 | — | — |
   | 14:15:04 | 0 | — | — |
   | 14:15:05 | 478 | — | — |

   Grouping by receive second gives the same picture. So the near-silence at 14:15:01 is in the venue's published
   stream, not a local receive stall: messages are sparse when counted by the venue's own timestamps.
4. **Normal receive delay** in the surrounding minutes is about 10 ms (median). During the bursts at 14:15:00 and
   14:15:02 (750–800 messages per second) it rises to 0.1–0.3 s.

**Reading.**
- At this window start the REST endpoint served a book that the public WS stream had not yet published. The
  stream's next burst, about 1 s later, brought the rebuilt book close to it but never to equality.
- This is consistent with publication batching or lag at window open. It does not establish recorder loss or a
  reconstruction defect. The strict G10 failure stays.
- For research, the episode supports quarantining a bounded interval around window opens and around venue
  publication gaps, which the segment design (question 1b) should decide.
- It also makes window opens the first stress case for the timing work (point 3).
