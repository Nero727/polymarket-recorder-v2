QMS #107r2 — production-start ruling

Model: **gpt-6-astra**, confirmed by the CLI header.

**Verdict: APPROVE the pinned files for the operator's supervised production start. B1 and B2 are repaired. No remaining blocking safety or captured-data loss/corruption defect was found in this narrow review. No further code change or review round is required before executing the reviewed install/start procedure.**

All nine dispatch hashes, the five-file staging manifest and all sixteen recorder-package pins match. I ran **43 independent local checks**: 28 rollback/sync/watchdog/space-condition cases and 15 install/start cases, plus shell syntax checks. Reviewed files were unchanged; AWS was not accessed.

| Item | Ruling / evidence |
|---|---|
| B1 — rollback | **REPAIRED.** Failed disable, enabled/unknown enablement and a still-active recorder all refuse rollback before touching the watchdog or sync. Disabled + stopped succeeds, restores sync and writes the marker. |
| B2 — sync | **REPAIRED.** Copy failure, short copy returning success, failed/short prefix reads, compression failure, low space, lock refusal and failed temporary-directory creation abort before rclone. The existing good remote stand-in survives. Upload failure exits nonzero without DONE. Valid gzip, unfinished-gzip/source fallback and complete-line snapshots pass. |
| E1/E3 — install/start | **MET.** Wrong original-sync hash, low disk and inactive sidecar refuse installation before changes. Failed unit verification prevents sync replacement and enablement. Successful install enables the recorder last. Start refuses failed verification, stale/malformed health, stopped timer, changed unit/package pins, low space, inactive sidecar and an existing start marker. |
| E2 — disk condition | **ACCEPT 2.5 GB.** Keep 5 GB for the supervised first start, the 3 GB sync staging policy and the 1.5 GB stop-only emergency trigger. I do not require 5 GB for every restart. Threshold boundary cases and disk-query error behavior were checked. |
| E4 — isolation/location | **ACCEPT.** Keep the separate `raw_v4` legacy directory, private raw tree, single PM connection and `dev` namespace. The additive legacy sync input is appropriate. No new trading, cancellation or credential-output path was found. |

The ordinary low-space condition exits 1 and skips startup; systemd 255 does not loop `Restart=always` on that skipped condition. An explicit watchdog stop also suppresses automatic restart. Clearing disk space alone does not resume recording. [systemd 255 implementation](https://raw.githubusercontent.com/systemd/systemd/v255/src/core/service.c), [service documentation](https://raw.githubusercontent.com/systemd/systemd/v255/man/systemd.service.xml).

**Non-blocking qualifications; no pin change requested:**

- The watchdog's phrase “so the root filesystem never fills” remains an overclaim. Polling and shutdown take time, other writers continue, and staging checks are point-in-time checks. Gzip can slightly exceed its input size, so the prefix-length allowance is not a literal incompressible upper bound. The substantial reserve is an acceptable initial policy, not a guarantee. Disk runway still needs the operator's storage decision; no deletion or Phase-B raw sync/pruning is approved here.
- “ANY failure aborts” applies to staging failures: a pre-existing source gzip failing its initial integrity test is explicitly skipped and logged, while other valid files may upload. This cannot publish that corrupt gzip; DONE does not certify every source file.
- `check_prod.py` remains a manual diagnostic. `expected_full_windows` includes the current started-but-unfinished window; require `window_ts + 900 <= checked_time` when discussing completed windows. `connection_after_start` uses first-message time. A `read_races` entry also needs inspection because that list includes gzip/I/O failures, not only files disappearing during rotation.
- Continue the already agreed +35/+65-minute checks and 24-hour observation, retaining restart, disk, memory and capture-loss evidence. The #105 research/capacity qualifications remain; approval here does not certify complete event capture or sustained capacity.

Evidence: `check_review_r2.py`, `latest_checks_r2.json`, `check_start_install_r2.py`, `latest_install_start_checks_r2.json` and their fixture directories. These are Windows/Git-Bash simulations with remapped scratch paths, stubbed services/install ownership and a local remote stand-in; they do not establish live systemd, Linux permissions or a real Drive transfer. The first install harness hit a Windows permission-setting error; its corrected install stub tests sequencing and copying, not Linux ownership. Earlier review files and evidence are preserved as `REVIEW_107r1.md`, `required_changes_107r1.json` and their original fixtures.

For the operator: I approve starting the recorder with these files and observing the first windows and the next 24 hours; the safety repairs passed, while the short disk runway still needs attention.
