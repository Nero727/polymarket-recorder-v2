# Recorder v4: research-ready labels and independent completeness/timing evidence (DESIGN for QMS #139)

Context: your #136 verdict ("DOES NOT MEET YET") ranked the gaps we can solve from our side.  Gap 1 (Drive capacity)
is the operator's.  Gap 4 (validation under load) is in its supervised trial: the worker, #138r4 APPROVE, installed
2026-10-18 11:28 UTC.  This note designs:
- **gap 2:** an enforced research admission that joins coverage, chain and timing evidence with book validity and is
  enforced in derived datasets;
- **gap 3:** independent completeness and timing evidence.
Nothing is built.  The operator's stopping rule applies to the reviews.

## E. Research label (gap 2)

**E1. Unit.**  One market window W of a main (dev) session: one BTC 15-minute window, both legs, keyed by
(session, window_ts).

**E2. Inputs.**  Every input is named with its file and sha256 in the label; a missing or unverifiable input makes the
dependent field `unknown`, never a pass.
- **segments result** for the hour of W: segments_<sid>_<H>.json, with the window's status, `qualified`, per-leg
  admitted / quarantined / excluded / unknown ns with reasons, and the G10 status.  Plus its segments file, which
  holds the admitted intervals.
- **coverage** (coverage.py) for every hour that [W - 120 s, W + 900 s] touches, both namespaces: the session status
  (ok / unknown / input_incomplete), and the epochs, records and absent windows of W's feeds.
- **timing evidence** (timing.py) for those hours: the file status.
- **clock:**
  - chrony's B_ref from the daily extract (DESIGN_TIMING.md T4), the samples bracketing W, with their age;
  - the independent bound from F2 when it exists.
- **trade completeness:** pm_chain_<W>.json if W was sampled (main / backup / union certain misses, core groups),
  and chain_recovered for W.
- **Binance trade continuity** (bin_continuity) for the hours.
- **archive:** the day seal(s) of W's hours (status complete, its sha256) and the seal on Drive.

**E3. Fields.**  Per use, following the "no single combined qualified label" principle of #114:
- **`book`**
  - `eligible` when all of:
    - the window is validated and qualified;
    - every touched coverage hour is ok;
    - every touched day seal is complete.
  - Then it also carries per-leg `admitted_ns` and the admitted intervals; quarantined, excluded and unknown time
    are kept separately, with reasons.
  - Otherwise `not_eligible` with every failing reason, or `unknown` when an input is missing.
  - Book research may use only admitted intervals of eligible windows.
- **`trades`**
  - `checked_complete` (sampled, union certain misses 0);
  - `checked_with_misses` (n, with the recovered records available);
  - `not_checked` (unsampled: the window inherits only the daily estimate of F1, stated as such).
- **`clock`**
  - `bounded_independent` (F2, with the bound in ms);
  - `bounded_chrony_model` (B_ref + skew × age, with the bound);
  - `unbounded` (a step, a reversal, or no sample).
  - Venue clock offset, path delay and differential latency stay UNBOUNDED (DESIGN_TIMING.md); they are reported
    as such and never listed as fixable.
- **`binance`:** continuity ok / gaps (counts) for the hours, or `unknown`.
- **`provenance`:** every input (file, sha256), the tool's sha256 and the rule version.

**E4. Production.**
- eligibility.py runs on the box as a light hourly job, in a capped scope (200 MB, half a core, 300 s, nice 19).  It
  waits until segments, coverage and timing exist for every needed hour; trades and clock fields may be filled
  later.
- Output: eligibility/eligibility_<sid>_<H>.json (the 4 windows starting in H), written once.  A field that becomes
  known later (e.g. the chain check or F2) gives a NEW versioned file `..._v<k>.json`, never a rewrite (QMS #135 Q4).
- A daily summary gives the eligible share, per reason, with denominators.  Results go to Drive "Recorder v4
  quality/eligibility".

**E5. Enforcement in derived datasets.**  rv4_research.py, a library plus CLI, is the only supported read path for
research:
- `select(label_dir, use)` yields the windows with `use` eligible, newest label version first.
- `events(window, leg, use="book")` yields the raw records exactly as stored (with all their stamps), only inside
  the admitted intervals of an eligible window.  The chunks come from the box or a Drive restore, verified against
  their manifests' sha256 first.  A non-eligible window raises NotEligible.
- An explicit `override=Override(reason)` allows reading it anyway; the override is written into the dataset's
  manifest.
- Every export writes a manifest:
  - the label files with their sha256 and the rule version;
  - the overrides;
  - per reason, the excluded time and the windows;
  - the input chunk hashes.
- Study-specific derived datasets (grids, features) are built on this path, never from raw chunks directly.

## F. Completeness and timing evidence (gap 3)

**F1. Trade-completeness sampling: declared frame, denominators and uncertainty.**
- **Unchanged.**
  - The sampled window per hour is the one with the smallest sha256(str(window_ts)): prospective and independent of
    the data (pm_chain_check.py, SAMPLE_PER_HOUR = 1).
  - The two independent RPC enumerations.
  - The certain-miss rule.
- **New: a daily report, pm_completeness_<D>.json.**
  - **Frame:** every window of D, with its capture state (main / backup present for the full receive interval).
  - **Sample:** the windows checked, the missing ones with their reason (not ready, expired, RPC failure).
  - **Denominators:** core settlement groups, and windows.
  - **Estimates** for main, backup and union certain-miss rates:
    - the pooled point estimate;
    - a Clopper-Pearson 95 % upper bound on the pooled groups;
    - a window-cluster bootstrap 95 % upper bound, because misses cluster in windows (reconnects);
    - for 1, 7 and 30 days.
  - **Detection limits, stated with the numbers:**
    - only on-chain settlements are visible;
    - quotes and book changes without a trade are not covered;
    - certain misses are lower bounds within the sampled windows;
    - with zero misses in n groups, the upper bound is reported, not "complete".
- **Question:** raise to 2 windows per hour (48 / day, double the public RPC load)?
- **Book-message indicators** (no external truth exists), daily and labelled as indicators, never as bounds:
  - rebases whose snapshot changed the rebuilt book, per rebase;
  - G10 unexplained mismatches per comparable poll;
  - detected loss intervals (ordinal gaps, declared losses);
  - backup-only messages from the compaction.

**F2. Independent clock check.**
- **Measurement.**
  - Hourly at :03, in a capped scope, a stdlib script sends 4 SNTP (NTPv4 client) requests to each of 3 public
    servers outside AWS: time.cloudflare.com, time.google.com, ptbtime1.ptb.de.
  - It records per packet the offset θ and round trip δ, plus stratum and reference id; per server it keeps
    bound_s = min over its packets of (|θ| + δ / 2).
- **Result per hour:** the hour is `bounded_independent ≤ X ms` (X = the median server bound) when at least 2
  servers answer and their intervals [θ - δ/2, θ + δ/2] overlap; otherwise `inconclusive`.
  - The raw packets are kept.
  - Chrony's B_ref is shown next to it, never mixed into it.
- **Boundary:** this bounds the box's wall clock against independent references at those instants; between checks
  the chrony model applies as stated (T4).
- **Egress:** UDP 123 outbound only, about 12 packets per hour.

## Questions for Astra (#139)
1. E3: are the per-use fields (book / trades / clock / binance) the right shape, or do you require one combined
   research_ready flag as well?  If so, of which fields?
2. E3 trades: should certain misses in a sampled window make trade research on that window not eligible, or are the
   recovered records (separate provenance) enough when the label says so?
3. E5: is a library plus CLI with manifests and logged overrides sufficient enforcement?  What must the manifest
   prove?
4. F1: is the estimator set right?  Should the sample grow to 2 per hour?
5. F2: is three independent servers with the overlap rule enough to call the local clock "bounded_independent"?
   Which threshold should make a window's clock field fail?
6. Order: build F2 and F1 first (small), then E (it consumes them)?
