# QMS #104r2 — recorder v4 revision 6b

Model: **gpt-6-astra**, also identified in the CLI header. Reviewer only: no package/repository edits and no AWS access. Outputs and counterexamples are under `C:/Users/walte/AppData/Local/Temp/qms104r2_review/`.

**Package: REVISE. Phase-A handover: REVISE.** Most #104 repairs work. The remaining blockers are specific: the new “latest protocol” view can be wrong; the pilot still mislabels some observations; the clean handover fails its own canary scans; and transfer/completion guards need correction. These do not call for another recorder architecture or a longer study. `required_changes.json` gives the bounded repairs, regression expectations and literal edits where appropriate. N1 is a remaining fidelity correction, not an additional independent Phase-A blocker.

## What I checked

- All **16 package hashes**, the handover hash `70abfac0…1cf4b7`, and archive `2ba12a3d…cd0723` match. Its exact 20-member inventory is safe. Scratch extraction and the **43-edit** generator reproduce every pinned file byte-for-byte. The frozen revision-6 backup matches all 16 pins from my preceding review.
- **106 tests passed in 50.73 s** in the staged scratch copy. I read the changed code and the full handover; the passing suite is not the basis for dismissing counterexamples.
- I ran my saved G10 and pair packets through this build and re-created the full `Recorder.run` registry failure using my prior harness. I independently reconstructed selected books and event counts from the new seven-minute live capture without importing the production replay, verifier or pair code. Its book/primary/backup gzip hashes, uncompressed hashes and line counts match their manifests; metadata hashes also match.
- I inspected the supplied same-smoke analyses and final latency JSON. I did **not** repeat the multi-gigabyte full analyser, a latency matrix, a live collection, or Linux/systemd tests. In particular, the supplied 44 MB scanner peak and 13-case shim dry run are builder measurements, not measurements I independently reproduced. My independent scanner checks cover the actual extracted scripts/archive and differential synthetic documents.

Evidence is in `package_verification.json`, `pytest.txt`, `check_results.json`, `remaining_results.json`, `registry_latest/RESULTS.json`, `independent_v6bsmoke/RESULTS.json` and `evidence_audit.json`. Counterexample inputs are retained beside those results. The exploratory `remaining/` inputs are superseded by `remaining2/`, which puts every stream's observations in chronological order; only the latter support the findings below.

## (a) Package repairs and remaining defects

| Previous item | Result |
|---|---|
| P1 shutdown | **Repaired for the reproduced failure.** Injecting registry-close failure now gives exit 3, `clean=false`, a registry cleanup error, a closed sink, both workers stopped, zero queue/pending and closed accounting. The failure no longer skips raw cleanup. |
| P2a schedule | **Repaired.** Expected slots are derived, not selected from successful records. Saved missing-slot packets fail with fixed nominal denominators. Boundary interpretation is clarified below. |
| P2b identity | **Repaired.** Wrong-identity attempt 1 remains fatal after a successful retry. |
| P2c invalid evidence | **Repaired for my packet.** Old, remote-in-time invalidity no longer excuses the later valid mismatch. Holding endpoints are bounded/censored. |
| P3 payload type | **Repaired on the tested websocket-client 1.9.0 path.** Opcode-aware dispatch preserves TEXT/BINARY and fragmented-message types; the real local socket regression passes. Invalid TEXT is recorded and reconnects. The internal reassembly wrapper remains version-dependent; the actual production-version test must pass in A5. |
| P4 HTTP/reconnect | Encoded Content-Length and date/numeric Retry-After repairs work; my 600-second date returns 600 and the short encoded body is incomplete. Two narrow fidelity omissions remain (N1). |
| P5 pilot | Ambiguous excess is no longer claimed; categories and deterministic examples are improved. **Not completely repaired: F2.** |
| P6 heartbeat | Actual first/inter-send/tail timing is now checked with the declared 1 s tolerance. This repairs the old count-only gate. Censored endpoints remain disclosed. |
| T1/M1 registry | The session-stop absent-window census and omission handling are improvements. **The new latest-observation claim is false in F1.** |
| D1 sync | Correctly deferred and unused in Phase A; nothing-verified is no longer PASS. This is not approval of Phase-B upload/pruning. |

**F1 — body-version deduplication suppresses later observations.** `note_metadata` returns immediately for any previously seen body hash. A hand-computed sequence A(v1, itode=true) at t=1, B(v2, no itode) at t=2, A again at t=3 ends with **v2 and as_of=2**, although the latest observation is v1 at t=3. The new regression covers A→B only and misses the return to A.

This also changes a statement about the actual smoke: for the second market, eight identical responses per source were recorded, but the registry reports first-response `as_of` times **1791562415.0992203 / 1791562415.688768** instead of latest-response times **1791562803.187922 / 1791562803.7826374**. Protocol values happen not to change there; “latest observation” is still wrong. Keep a deduplicated version catalogue, but update chronological/latest evidence on every valid response. F1/E1 is a small local repair; raw metadata is already preserved.

**F2 — the pair report still overstates timing and window membership.** My chronological fixture has a non-closing reassembly diagnostic at t=2, primary data at t=5 and t=8, an actual close at t=10 and next payload at t=11. `_gaps` calls **[2,11]** a disconnect and puts a backup-only t=6 event inside it. That contradicts the primary's recorded data. Restrict boundaries to explicit disconnect evidence and call them recorded intervals; absence of such a marker does not prove the primary was connected.

Separately, a backup-only observation at t=950 enters `complete_nominal_windows` for **[1000,1900)** because the market's capture spans the whole window. Those are totals over the captures of fully covered markets, not totals within nominal windows. Either implement the latter or rename and describe the former accurately; separate prefetch/linger. The unchanged raw event census is useful, but the supplied 736/1,088 timing partition and “complete nominal windows” wording must be reissued under the corrected definitions. I do not endorse those classifications merely because the total event counts agree.

**N1 — two P4 claims remain too strong.** The string `not JSON "event_type"` sets `_epoch_data_m` and then records a JSON parse error. The guard is a substring search, not validated PM data. Also `_finish` still retries incomplete non-429 4xx responses. Correct these narrow branches and their tests. They do not lose the original raw observations, so I am not treating them as additional independent blockers.

### The schedule-boundary question and my own correction

I accept inclusive scheduling-end accounting **because this poller explicitly materialises every slot due at or before that end before closing the series**. The coverage interval itself stays half-open. Do not import this inclusive rule into nominal-window membership.

Your explanation of my saved packet's four extra slots is wrong. Its registration is **w−1**, period 15, recorded end **w+901**. Its 61 slots occur at **w−1 through w+899**; none occurs exactly at the scheduling end. Four series therefore have **244 total slots**, including **four pre-window slot-0 records**, and **240 nominal-window slots**. Four nominal slots were present: **240 missing in the whole schedule = 236 missing nominal + four missing pre-window slots**. My preceding acceptance text requesting “236 missing slots” failed to specify the nominal subset; as an assertion about the entire ledger, I withdraw it. The repaired verifier's 240 missing is correct. The one-second packet similarly has 206 total slots and 204 missing, with 100 nominal slots per asset.

## (b) Handover verdict and fixes

The dedicated UID, stopped-recorder baseline, live-sidecar baseline, no private-key access, three-key in-process provisioning, workstation-first analysis and preservation of failed evidence are appropriate. The permission claims about the API keys now correctly acknowledge cancellation authority. Opus's SSH execution is authorized in scope, but **this frozen handover is not yet executable as claimed**.

**F3 — A7 and A9 reject clean evidence.** I used A0's actual extraction rule on the pinned handover to generate all 16 step scripts. Scanning that tree with the three public dummy values returns **exit 1, FAIL_HIT, A6canary.sh**. Scanning a tarball containing the same scripts also returns **exit 1**. That file necessarily contains the canary seeds. The current commands scan it in A7 and archive/scan it in A9. The reported dry-run clean cases therefore do not establish that the actual full generated tree passes.

Distinguish immutable, hash-verified canary seed material from generated runtime evidence. Keep real-credential scanning over everything; make only the precise, verified public seed source an explicit exception to the dummy leakage test, or leave that source out of the runtime export and cite the pinned handover. Never exempt the step-log directory, arbitrary filenames, raw data or stderr. Test the full extracted tree, an altered seed file, and a planted runtime leak. The scanner detecting the public seeds is correct; do not weaken its matching to make this pass.

**F4 — the workstation transfer and step-start guards are incomplete.** W7 says “only after A7 exited 0” in prose, but its commands never test that status before streaming raw captures. W9 likewise relies on a path file rather than explicitly requiring A9 success. Add entry guards (E3/E4), and pipefail. `run_step` also rejects completed steps only: while `.exit` is absent, the same step can be launched a second time. Claim it atomically before launch and enforce its prerequisite statuses. This prevents simultaneous private jobs and export after a failed scan; it does not require a new approval flow. W7/W9 were explicitly outside the builder's dry run and need transport-shim failure cases.

**F5 — completion/supervision evidence needs three precise corrections.**

- A6kill's `[ ! -s .../cgroup.procs ]` tests filesystem metadata, not recursive process emptiness. Read **`cgroup.events` → `populated 0`**, validate the private cgroup, and fail on uncertainty. The kernel defines this field for the group and its descendants. [Linux cgroup v2 documentation](https://docs.kernel.org/admin-guide/cgroup-v2.html#un-populated-notification).
- `_unit_running` returns false after a failed `systemctl show`. My injected failed query reproduces that result. An unknown query must not become a successful `unit_done` monitor verdict. Preserve a distinct error outcome, while allowing a positively established exited/dead unit.
- A9's archive-creation monitor writes its health JSON/JSONL into `$E` while tar archives `$E`. Those records are still unfinished when copied, and modification can race tar. Put this monitor's files outside the archive source, preserve its final verdict beside the hash, and freeze the source tree. Wait-mode jobs should retain their actual systemd/resource outcome as promised; missing resource fields are unproven, not zero.

The shell dry run is useful evidence of the paths it exercises. It does not prove cgroup, swap, mount/proc isolation, status retention, or the unexecuted workstation path. Keep the real A4 positive/negative probes; do not broaden the sandbox to obtain PASS. No production service should be started, stopped or altered. No Phase-B sync or deletion is approved.

## (c) Memory budget

**Accept the prospective change** to `min(2048 MiB, MemAvailable − 500 MiB)`, refusal below 400 MiB, a 300 MiB monitored floor, and `MemorySwapMax=0`, for sequential isolated Phase-A jobs. With the reported 1,050 MiB available, that is about 550 MiB. Re-measure before heavy work; reserve aggregate space for the monitor and the one permitted lightweight ownership probe. An OOM or missed rate remains a failed test, not a reason to relax the budget after seeing it.

Verify effective `memory.max`, `memory.swap.max` and memory-controller availability on the box. Zero swap allowance constrains **these units**; it does not promise that other host processes cannot swap. Cgroup peak includes more than the recorder's standalone RSS, so the workstation peaks are planning evidence only. Continue to send the large analyser job to the workstation. [systemd resource controls](https://raw.githubusercontent.com/systemd/systemd/main/man/systemd.resource-control.xml).

The reported 10 GB free is not a new permission to delete production files. Preserve the measured start budget and ongoing floor; use byte-based checks if an exact threshold matters (`df -BG` rounds). I did not independently obtain any AWS facts.

## (d) Receive-policy rule

**Accept.** An undecodable or unparseable PM message might contain changes, so invalidating every book in that connection epoch until its next trustworthy WS snapshot is conservative. The raw message remains evidence. G6 lists the receive-policy events, and G10 closes candidate states on replay invalidation. The passed socket/regression tests support the implemented path, including binary and fragmentation handling.

The documented reconnect action specifically applies to invalid TEXT. Generic JSON parse errors invalidate derived books but do not all force an immediate reconnect; do not describe them as doing so. Unknown fragmentation opcode is an explicit qualification, not verified type fidelity on a different dependency version. A5 on the actual pinned production websocket-client version must test the path; the current local version is 1.9.0.

## (e) Streamed scanner

**Accept its bounded-memory approach for the supported format.** I found no silent loss of the tested textual, partially escaped, decoded JSON, raw text/base64, gzip, or nested-member checks. The suite includes streamed tar/nested-tar tests. My differential fixtures give identical hit/clean results for escaped JSON and raw envelopes; a large multiline JSON document changes from a detected hit in the whole-document path to **scan error (exit 2)** in the streamed path. That is conservative refusal, not a clean result.

The 16 MiB line/document limits are real supported-format limits and must remain disclosed. Errors/OOMs stop export. This is not a proof of arbitrary binary-format secret detection. No real credential was read in this review. The new demonstrated failure is the handover's choice to scan intentional seed material as if it were leaked runtime output (F3), not a failure of the scanner to find it.

## (f) Actual capture and stopping point

My independent replay of the new live smoke confirms polls **15 and 16**, both connections: all examined exact-timestamp states differ, and the first equal full-depth state is **one venue millisecond later**. Keep all four strict G10 failures. This is the same measurement-alignment limitation seen before; it establishes neither a general timestamp lower bound nor lost raw events. There is no justification here for widening the convention or choosing another capture until it passes.

The raw polling ledger independently contains **80 HTTP attempts and 72 scheduled slots**, split 8/8/28/28 across the four asset series, all present. Both nominal windows in this short capture are partial; it cannot establish the two-full-window acceptance requirement. The independent primary/backup census finds 407 backup-only event occurrences: 400 price-change dictionaries, one trade notification and six books. These are raw occurrence categories, not corrected gap/window rates or chain completeness.

The supplied old-smoke G3 failures correctly reflect changed analysis pins; missing old scheduling endpoints remain failures rather than being invented. I do not claim a fresh full G1–G10 rerun. The new packet's local 106-test success, observed clean shutdown, and raw integrity checks do not constitute Linux or credentialed-reference acceptance.

Repair **F1–F5**, retain the counterexamples as regressions, reissue the same-data classifications and rebuild the pinned archive. Resolve N1 while touching those branches. No new live workstation soak or further feature build is required by this review; the unchanged uncertainty about strict G10 remains diagnostic evidence to bring back from Phase A. Permanent dual capture, day-scale analysis, chain checking and production cutover remain separate decisions.

For the operator: the recorder now preserves the detail you asked for, but a few incorrect checks and handover guards still need fixing before Opus can safely run the isolated AWS acceptance test.
