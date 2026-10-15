**Yes for carefully scoped descriptive research; not yet qualified for continuous event-level order-flow, precise fills or subsecond lead–lag claims.** The recorder is operationally stable by the supplied account; this sample reveals a substantive book-consistency issue.

QMS #111, 2026-10-15. Model: **gpt-6-astra**. Read saved results/source and spot-checked only the two small REST chunks and manifest metadata; no full replay, suite, AWS access or reviewed-file edits. Details: `spotcheck.json` beside this opinion.

**Artifacts versus findings**

| Item | Ruling |
|---|---|
| 130 `uncomparable_no_connection` | **Sample/lookup artifact, not 130 outages.** Four polls belong to the 12:45 market and 126 to the 13:00 market. Neither registration series starts inside the sample. The verifier derives feed names from those missing starts, then looks up a nonexistent feed key. All 130 actual REST records have connected request **and** response epochs. |
| Missing starts/ends/triggers/summary | Consistent with cropping: the four orphan series ends belong to those left-edge markets; the four missing scheduling ends/window-end triggers belong to 14:45 and prefetched 15:00. An ongoing session has no shutdown summary; the generic “did not shut down cleanly” message does **not** establish an unclean shutdown here. Six fully bounded windows are 13:15–14:45. Keep the overall result FAIL; report boundary issues separately rather than waiving the actual mismatches. |
| “Loss from ordinal 1” | Consistent with the omitted prefix: the first supplied manifest ordinal is **128,932,802**, and the reported invalidation affected zero books. It is not evidence of production loss of those earlier records. |
| Two mismatches | **Substantive unresolved disagreement.** Polls 40113/40114, one complementary-token pair, at **14:15:01.129 UTC**, not 13:35. Each has 32 differing price levels against its valid same-timestamp candidate; the saved +1…50 ms diagnostic finds no valid matching state. This is one paired episode, not two independent failures. Nearby exclusions do not excuse it; the evidence does not identify whether publication, alignment or reconstruction caused it. Do not widen the tolerance until it passes. |
| G5 exclusions | The 1,076.1 summed book-seconds is supported by the saved result. **6–7% is not an established exclusion rate**: measure exposure on the same asset/epoch/window bounds, with prefetch, linger and sample edges handled consistently. “22/26 valid at end” is stored state status, not a time-coverage rate. Initial provisional exclusions are also affected by missing pre-sample context. |

The 830 slots with zero missing and the six windows passing coverage floors describe the verifier's included schedule, not complete event capture. The 366,179 unapplied changes remain raw evidence; they are not automatically usable OFI observations. Until the disagreement's duration is bounded, quarantine its affected market/epoch from claims requiring trustworthy depth; do not assume only the two sampled instants are affected.

| Research use | Ready? | Required boundary |
|---|---|---|
| Continuous L2 delta OFI, depletion/queue dynamics | **No, as a continuous tape.** | Reconstruct and validate contiguous segments first; no differencing across exclusions or snapshot resets. Aggregated changes do not by themselves identify every order/cancel or queue rank. |
| Descriptive spread/depth/volatility | **Yes, conditional.** | Use audited valid segments and measured exposure; test sensitivity to excluding entire affected windows and busy periods. |
| Markouts / adverse-selection proxies | **Yes, conditional.** | Validate trade labels/settlement as appropriate and quote baselines/horizons, report staleness and exclusions; descriptive signed revisions do not establish informed trading or causality. |
| Trade-level studies | **Yes for recorded notifications; no for a complete executed-trade population.** | On-chain enumeration/reconciliation is needed for execution counts, volume and missingness claims. Historical task-7 miss rates are not current-v4 measurements. |
| Millisecond/subsecond lead–lag | **Not yet.** | Natural-load receive delay, cross-feed clock alignment and backlog need qualification; nanosecond stamps and low sink queue age do not establish arrival accuracy. Coarser horizons require sensitivity checks too. |
| Resolution / longer-horizon forecasting | **Yes, conditional.** | Verify dated market rules, actual benchmark and finalized payout; use independent forward samples. This audit did not validate those fields. |
| Exact fills / executable profitability | **No.** | L2 plus notifications does not establish queue priority or execution; fee/latency assumptions and an execution model need separate validation. |

**Next research-quality work, ranked:**

1. **Repair the audit sampling contract and investigate the 14:15 episode:** include warm-up/registration and end context, keep a fixed central interval, measure exposure and compare an independent reconstruction; preserve the original strict failure.
2. **Reconcile a preselected production trade population against chain data:** preserve notifications and settled fills separately, with versions, finality, failed/ambiguous matches and missingness disclosed.
3. **Qualify natural timing and remaining resource growth before dual capture:** backup may recover missing events but cannot be assumed to resolve shared book semantics. Anon 365 MB and roughly ten days of Drive runway need operational follow-up; 6f did not establish bounded memory.

A paper must state the sampled periods/market scope, aggregate-L2 and notification semantics, known disagreements, measured exclusions and potential selection bias, unresolved completeness/timing limits, and the evidence supporting settlement/outcomes. A busy two-hour audit cannot certify the entire capture, and hash equality certifies copied bytes rather than their market meaning.

For the operator: **The recorder is producing valuable data and has stayed running, so there is a solid basis for scientific work. Some questions can already be studied with explicit quality filters, but the book disagreement and uncertain timing rule out calling the whole dataset research-ready. The priority is to validate and label what we have, not simply collect more of it.**
