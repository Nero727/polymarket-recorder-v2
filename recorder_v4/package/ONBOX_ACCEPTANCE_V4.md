# Recorder v4 — on-box acceptance procedure (QMS #99 gates)

Who: Phase A runs on the AWS box under AWS_HANDOVER_PHASE_A.md, which is authoritative for every Phase-A command and
supersedes conflicting commands here. Since 2026-10-09 the operator has authorized Opus to connect over SSH and run it
(after Astra approves the package); the operator decides the cutover.
Pre-condition: Astra's build review approved this package and these pins.

Revision 6 additions (QMS #103 / #103r1): the smoke runs with the REST /book verifier, the PM text heartbeat, the
adaptive PM reconnect, the CPython UTF-8 check, /clob-markets metadata and the market registry ON (defaults); the
analyser's mandatory G10 needs at least two fully captured windows, so the smoke must start ~3 min before a quarter
hour and last 50 min. Separately: the paired pilot of a second PM connection (`--pm-backup --drop-plan
"900:pm,1800:pmb,2400:all"`, 50 min, public profile, then `pair_compare.py`), the latency harness matrix
(`latency_harness.py`: library vs codec at 1x, codec at 2x, two connections, and the slow-legacy fixture), and the
loads now include the `book` stream (plus a dual-connection 1x load as R1 evidence). The load flags below were
corrected in revision 5 (`--max-queue-drain-s`, `--max-finalise-s`); the handover has the exact commands.

**Preserve each production service's operator-authorized state. recorder_v2.service is currently stopped and must stay stopped during Phase A; verify and protect any live sidecar and V3-6 bot separately.**

## 0. Pre-flight (5 min)

1. Back up the running v3 unit and configuration for rollback:
   `sudo systemctl cat recorder_v3 > ~/rollback_v3_unit.txt`
   Also copy the v3 source folder.
2. Confirm the clock is synchronised: `timedatectl; chronyc tracking`.
3. Check free disk space with `df -h` for the recorder disk, and record the Drive quota.
4. Record the development/forward retention horizon and upload-outage allowance. Before the soak, budget at least 8 GB/day for the new raw tree plus approximately 0.15 GB/day for legacy capture; this is a provisional floor, not an upper bound. Require space for at least twice projected retained bytes plus the larger of measured worst-case open/compression staging or 5 GB, and an explicit alert/runway threshold. Replace the provisional rate with the measured all-feed soak budget.
5. Stage the corrected package in a new isolated directory and verify every SHA256SUMS entry. Include the exact v3 reference required by the generator, tests and analyser: raw sha256 `7ecf436beab48094ae7fc2087daca9e641101a7598afb324b118be4bf64418e6`. Either vendor that reference in the package and update its three loaders, or stage it at their explicit sibling path. Prove test collection succeeds from this isolated layout. Create `evidence/` and each output directory before shell redirection; do not assume workstation sibling files exist on the box.
6. Use Python 3.10 or newer with `websocket-client`, and pytest for the offline acceptance tests. Record the interpreter and both dependency versions.
7. Reference credentials and isolation follow the corrected AWS_HANDOVER_PHASE_A.md A2–A4: only the operator-authorized three API values, a dedicated service UID distinct from production, private root provisioning and secret-free access probes. API credentials can cancel account orders; they cannot create a new wallet signature, and the reviewed recorder has no trading path. Do not describe hiding /home under the bot's UID as isolation, or promise that arbitrary holders cannot submit an already signed order. Never print a production .env as a sandbox test. No production-file permissions or editor history are changed during Phase A.

## 1. Offline tests on the box (gate: preservation and compatibility; book reconstruction)

`cd /home/ubuntu/rv4 && python3 -m pytest -q test_recorder_v4.py`

All tests must pass. Save the output as `evidence/01_tests.txt`.

## 2. Isolated live smoke run (gates: identity and containment; feeds and metadata; failure behaviour)

Start it about 3 minutes before a quarter-hour boundary, so the run covers at least two complete windows.

```
# Public development pilot: reference feed is explicitly disabled/incomplete.
# Credentialed qualification: the operator uses an isolated temporary service
# with EnvironmentFile=/etc/recorder_v4.env; do not source a root-only file as ubuntu.
mkdir -p /home/ubuntu/rv4_smoke/legacy /home/ubuntu/rv4_smoke/raw
python3 recorder_v4_proposed.py --out-dir /home/ubuntu/rv4_smoke/legacy --raw-dir /home/ubuntu/rv4_smoke/raw \
  --pm-throttle-ms 100 --spot-throttle-ms 50 --depth-n 999 --duration-s 3000 --drop-test-s 1500 \
  > /home/ubuntu/rv4_smoke/stdout.txt 2>&1
```

- The run lasts 50 minutes. The repaired drop-test block must force reconnect on every enabled feed, including BIN_TRADE and POLYBOLT, at minute 25. Record the participating feed list and prove a new epoch for each; revision 2 calls BIN, CB, PM, BIN_TRADE and POLYBOLT (when enabled). Previously it called only BIN, CB and PM.
- It writes only under `rv4_smoke/`.
- **While it runs,** check that production is healthy: the v3 log keeps growing and its heartbeat rows continue.
  Run `top -b -n1 | head -15` once, to record CPU and memory.
- **Kill test:**
  1. Start a second copy with `--duration-s 300 --raw-dir /home/ubuntu/rv4_kill/raw` and the same other
     arguments (its own `--out-dir`).
  2. After 120 s, `kill -9` it.
  3. Restart it once for 60 s.
  4. The restart must report the old session's `*.part` files in `session_manifest.json` → `recovered` (with the
     original sha256 and size, the prefix bytes and any tail's size and sha256). Each original `*.part` must be
     byte-identical afterwards (its sha256 equals `original_sha256`), next to a `*.recovered.jsonl.gz` whose
     `*.recovered.manifest.json` says `incomplete_tail`. A second copy on the SAME raw namespace while the first
     runs must refuse to start (exit 2, "owned by another live writer").
- **Canary run (G9, no real credentials):** run a third copy for 300 s (own `--out-dir` and `--raw-dir
  /home/ubuntu/rv4_canary/raw`) with the public DUMMY values written by `rv4_tools.py canary-env` (revision 6c, QMS
  #104r2 F3: the values live only in the pinned rv4_tools.py, never in a step script, log or archive; the handover's
  A6canary is authoritative). The PolyBolt auth must fail (documented: an `error` acknowledgement
  `auth_invalid`, or close 4001), the feed must end
  `unavailable` (reported), and the analyser, given the same dummy values (`--g9-env-file`), must report G9 PASS
  (zero files with any form of any canary).

Then run the analyser on each capture (`--profile public` without credentials; `--profile reference` for a
credentialed run). Exit 0 = PASS, 1 = FAIL, 2 = INCOMPLETE (a mandatory gate is NA, e.g. no outcome final yet):

```
python3 analyse_capture.py /home/ubuntu/rv4_smoke/legacy /home/ubuntu/rv4_smoke/raw/dev/session_<id> \
  --profile public --expect-drop-test --min-age-for-outcome-s 600 --stdout /home/ubuntu/rv4_smoke/stdout.txt \
  > evidence/04_analysis_smoke.json; analysis_rc=$?; printf "%s\n" "$analysis_rc" > evidence/04_analysis_smoke.exit
# Check analysis_rc explicitly; leave the JSON untouched. Apply the corrected Phase-A scan and containment rules.
```

Send back: `rv4_smoke/` and `rv4_kill/` as a tar.gz, `evidence/`, and the `top` output.

## 3. Load test (gate: load and storage)

```
python3 load_test.py /home/ubuntu/rv4_load --seconds 300 --rate 1316 --spot-rate 600 \
  --max-queue-age-s 2 --max-queue-drain-s 10 --max-finalise-s 60 --max-rss-mb 512
python3 load_test.py /home/ubuntu/rv4_load2 --seconds 300 --rate 2632 --spot-rate 1200 \
  --max-queue-age-s 5 --max-queue-drain-s 20 --max-finalise-s 60 --max-rss-mb 768
# each exits 1 if any frozen limit is exceeded, any record is dropped, unwritten or failed, the achieved PM/spot
# message or byte rate is below 95 % of the declared target, or peak RSS cannot be measured
```

- Keep the frozen 1x queue-age/drain/RSS limits at 2 s/10 s/512 MB and 2x at 5 s/20 s/768 MB unless a revised target is recorded before testing. Require zero loss/failure, clean verified drain, and a measured peak RSS on Linux; unknown RSS is unqualified, not PASS. Require achieved PM and spot rates of at least 95% of the declared targets over the planned production interval, with the corresponding payload-byte floor from pinned replay inputs. The script now supplies PM and Binance-bookTicker-shaped spot records; it tests the sink, not every live feed or the whole recorder. Exercise chunk rotation/compression and the complete configured workload in the isolated run and soak. Retain 1,316/2,632 PM and 600/1,200 spot messages per second as the current targets, increasing them if a measured peak warrants it.
- Increase the target when a larger measured all-feed peak makes the existing test insufficient.

## 4. Analysis by Opus on the returned capture, then summarised to Astra

1. **Identity and containment:** verify source/config pins, BTC m15 with also_m5=false, enabled feeds, paths and the isolated pinned v3 reference. Do not equate a configured reference feed with successful authentication or live prices. Existing recorder and sidecar health must remain intact.
2. **Integrity:** require a one-to-one correspondence between every finalized raw chunk and its manifest, in both directions; reject unmanifested, missing, duplicate or unexpected artifacts. Verify compressed/raw hashes, counts and producer/session/stream bindings against actual records. Check stopped producers/workers, empty queued/in-flight/pending work and closed accounting including internal control records. Exercise I/O/publication faults, an in-progress late producer, ownership refusal and interrupted recovery. Preserve failure evidence. Kill -9 is a process-crash test, not a power-loss or 60-second receipt-loss bound.
3. **Compatibility:** replay identical PM inputs through pinned v3 and v4, and exercise BIN/CB preservation. Separately compare the actual recorded measurement rows to their deterministic expected projection under the recorded throttle/depth and lifecycle schedule; missing or changed comparable rows must fail G4. State and account for keepalive/lifecycle exclusions explicitly. Additional documented args keys are accepted; raw-only feed lifecycle rows stay in raw. Simulated v3 == v4 alone does not certify the actual legacy file.
4. **Book reconstruction:** verify both legs, numeric price identity, deletion, binary JSON, malformed/unknown messages, batches, pre-snapshot state, reconnects and full loss-interval invalidation. Compare venue BBO at the declared whole-message boundary. An unexplained discrepancy must fail qualified replay or mark/exclude its full affected interval under a declared conservative rule; closing later or lasting only milliseconds is not an explanation. Preserve raw evidence and examples. Prove suppressed legacy updates survive raw capture. Add tick_size_change and market_resolved fixtures before calling those absent live types fixture-tested.
5. **Reference and health:** when enabled, demonstrate successful auth, both subscriptions, actual source, snapshot/live distinction, sequence/drop evidence, transient-auth recovery and a forced reconnect. Check separate payload, book, trade, live-reference and successful durable-write clocks, plus queue age. Without credentials record explicit reference-dependent qualification failure, while allowing a labelled public development pilot.
6. **Metadata and outcomes:** inspect actual initial rule/tick/fee/asset/deployment fields, not just HTTP 200 counts. Demonstrate start/reconnect/periodic/end observations. Follow a preselected captured window to an identity-mapped payout at an identified finalized block, or report pending/deferred honestly. Reproduce outcome overflow/restart and corrupt-state handling: evidence cannot be deleted because an enqueue returned an ordinal. Preserve six-hour unresolved cases for slower polling/backfill.
7. **Independent trade check:** preselect one complete pilot window, verify the cohort's supported contracts/assets, enumerate at two providers and match chain to raw WS and back. Disclose omissions and failed/unavailable transactions; fix local loss or unexplained identity/decoding mismatches. Zero upstream omissions is not required.
8. **Secrets and copies:** use in-process credential/canary scanning that reports counts and paths only; never place real values in grep arguments. Scan decompressed/decoded raw, legacy, stdout/stderr and evidence artifacts, including error paths. Demonstrate a finalized copied object's hash before retiring any local sole copy. Keep failed/tail evidence outside normal research publication.
9. **Revision 6:** G10 (REST/WS sampled state agreement) with its per-poll classes, coverage per full window and
   every disagreement; the text heartbeat (PING/PONG per epoch, opcode text), reconnect timings and socket facts
   (TCP_NODELAY, no extensions) from G6; /clob-markets content and the registry from G7; the pilot report
   (backup-only changes inside/outside primary gaps per gap-second and per window, arrival differences, storage) and
   the latency matrix. Astra's rulings (QMS #104): the provisional-subscription-snapshot rule is accepted as a
   conservative exclusion rule; the codec UTF-8 path is accepted with opcode preservation (repaired in revision 6b),
   and invalid TEXT is reported as a G6 receive-policy event.
10. **Gate result:** declare the selected public/reference-enabled qualification profile and return PASS, FAIL or NA for each required property, with manual evidence recorded explicitly. Overall acceptance requires every mandatory property proven; NA is not a pass. G6 must identify every feed active at the forced drop and verify its subsequent epoch/snapshot or reference recovery, and qualify both enabled reference channels for freshness/source. G7 must assess required start/reconnect/periodic/end observations rather than any one good response. G8 must distinguish demonstrated final outcome from accounted pending/deferred state; G9 is untested without credentials/canaries. Preserve inputs, limits and results; use streaming summaries for daily volume where needed.

## 5. Development-day soak (gate: load and storage budget)

After 1–4 pass, either run v4 as the production recorder in the `dev` namespace (step 6), or run it in parallel
for 24 h. Measure the real bytes per stream per day, the compressed size and the peak message rates. Set the
storage plan to at least 2 × the measured retained bytes plus open and staging bytes.

## 6. Cutover (operator)

1. Install `recorder_v4.service`, which runs the same arguments as v3 plus the raw options below. Keep
   `EnvironmentFile=/etc/recorder_v4.env` if the credentials exist.
2. Start v4 about 3 minutes before a quarter-hour boundary, so its first full window has its initial book
   snapshot. Then stop v3 after that boundary and record both times.
3. The last complete v3 window and the first complete v4 window are written into the cutover record, together
   with any gap.
4. Rollback: stop v4 and start the saved v3 unit.

Production raw options: `--raw-dir /home/ubuntu/polybot_raw_v4 --raw-namespace dev`. The legacy `--out-dir` stays
as it is today.

Production sandbox design is deferred to the separate Phase-B procedure after Phase-A evidence is reviewed. Reuse the proven distinct service identity and containment, never User=ubuntu merely because the bot runs as ubuntu. Phase B must explicitly arrange minimum access to the legacy output without exposing bot files or changing bot ownership, and validate the actual private-key/proc isolation without printing contents. TimeoutStopSec=180 is an outer ceiling, not proof of a clean stop. No cat-based .env probe is permitted.

Drive sync for the raw tree: sync `*.jsonl.gz`, `*.manifest.json` and `session_manifest.json` only. Exclude
`*.part`, `*.tmp`, `*.tail`, `*.orphan-*`, `.writer.lock` and `outcome_ledger.json`. Verify that the remote hashes equal the manifests before
deleting any local copy.

## Task-16 note

The `forward` namespace is used only after the task-16 preregistration is locked. Then the operator fixes a future
window boundary, and v4 is restarted with `--raw-namespace forward` from that boundary. Development data is never
relabelled as forward data.
