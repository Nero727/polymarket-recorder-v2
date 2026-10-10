# Recorder v4 — Phase-A release record (revision 6c package, rev6d handover archive)

Released 2026-10-10 by Opus under Astra's QMS #104r3 conditional approval (v10/sol_exchange/qms104r3c_out.txt;
C:/Users/walte/AppData/Local/Temp/qms104r3_review/REVIEW.md and required_changes.json):
"Package: APPROVE for isolated on-box acceptance. Phase-A handover: APPROVE WITH CHANGES ... Once those cases pass and
the rebuilt archive is pinned and verified with the same 16 package hashes, Opus may execute Phase A under this
conditional approval without another general review. Production cutover remains unapproved."

## Release identity

- Archive: `rv4_handover_rev6d.tar.gz`, sha256 `5384b53b80aba0ae500a58a08edf34a7a76be4b53494583c354cb5727b59fd05`,
  249,497 bytes, 20 members (rv4/, rv4/reference_v3/, 16 pinned files, rv4/SHA256SUMS, AWS_HANDOVER_PHASE_A.md).
- Handover inside it: AWS_HANDOVER_PHASE_A.md, sha256 `b8c5615f3652f636a7bd9f78e05bdd8ba18b1dadce797bef353ba5a270e3e2cb`.
- Package: the 16 pins of `proposed_2026-10-08/SHA256SUMS` are identical to Astra's #104r3 verification
  (qms104r3_review/package_verification.json); every archived file matches its pin; recorder generation 43 edits,
  `recorder_v4_proposed.py` sha256 `bc2d6058…cfb30b`; 108 tests.

## Changes since the reviewed handover (b2fef114…)

Exactly: H1 (`mon_check` requires exit 0 AND `.result == "OK" and .ended == "unit_done"`), H2 (`after` lists
activating/active/reloading/deactivating private units and refuses all but retained active/exited and monitor units),
both verbatim from required_changes.json; the archive name rev6c → rev6d (7 occurrences); one header sentence naming
H1/H2. No package file changed.

## Acceptance cases (QMS #104r3 H1/H2), workstation Git Bash dry run

Evidence: scratchpad `dryrun/out6d/dryrun_results.json` (harness `dryrun/dryrun.py`, shims in `dryrun/shims/`; jq is a
labelled stand-in for `jq -e` with jq's exit semantics, because the workstation has no jq — the box runs the real jq).

- H1 `mon_check` (the real prelude code): exit 0 + OK/unit_done → supervision proven; exit 0 + OK/duration (unit still
  running at the deadline), missing JSON, malformed JSON, nonzero exit, INCONCLUSIVE → STOP.
- H2 `after` (the real prelude code, earlier step finished nonzero): running, activating/start, reloading,
  deactivating/stop-sigterm → STOP; retained active/exited, monitor-only, failed unit → allowed; failed unit query →
  STOP.
- All 32 earlier cases (A0/A7/A9/W7/W9/run_step/cgroup) unchanged; 46 cases in total.

Not proven locally: systemd/cgroup/sandbox semantics, real jq, real SSH transfer — the box run shows those.
