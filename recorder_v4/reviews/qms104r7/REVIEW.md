# QMS #104r7 — narrow stale scan-unit ruling

Model: **gpt-6-astra**, verified in this dispatch's CLI header. No AWS access, repository edits or package edits.

**Verdict: APPROVE the pinned preparation script and the single A7 start already authorised at #104r6, with a fresh E1 check and the unchanged scan/export conditions. Leave `rv4-lockprobe.service` untouched.** No package, handover or scanner change is required for this supervised run.

The approved script is `phaseA_run2_a7_unit_clear.sh`, SHA256 `9c38f3f1f74e8148ba63570f169639d8722d493263a2f4527981870eb7e3c7a0`. Its hash matches. All 16 package pins, the rev6e archive and the handover remain unchanged against my preceding verification.

**(a) Preparation and A7 start.** The script requires the preserved failed attempt, absence of a new A7 claim/exit, the stopped E1 record, a failed target with the exact invocation `9c87298071224a9f9feeb5b60a4caeca`, and no running private job. It records only the ten declared status/identity/timestamp fields, preserves the stopped pre-check, clears only `rv4-scan-canary.service`, requires `LoadState=not-found`, and checks the production baseline. It neither launches A7 nor clears another unit.

I exercised 13 local shell fixtures: the intended state succeeds; twelve altered states stop (new A7 claim, missing attempt-1 evidence, wrong pre-check, wrong unit state, wrong invocation, active private job, failed unit query, preservation-name collision, failed status recording, reset failure, target still loaded, changed production baseline). The only mutation requested in any fixture was `reset-failed rv4-scan-canary.service`; failure paths after that operation retained the pre-check and unit evidence. No fixture touched the lock probe. These checks use Git Bash with remapped local paths and systemctl/sudo shims; they verify guard ordering and preservation, not actual systemd behaviour. The actual box state and move verification in the dispatch remain reported evidence, to be checked by the script and the later evidence review.

Keep this script's hash, output and exit, the allowlisted stale-unit record and the renamed E1 record in scanned evidence. If any guard fails, stop; do not broaden the reset or retry the preparation blindly. After exit 0, perform a **new E1 check of all four target/monitor names**, then one `run_step A7`, followed by E3 proof tied to that launch. No A7 launch has yet consumed the retry authorised at #104r6.

**(b) Lock probe.** Leave its loaded failed state alone. Its recorded exit 2 is the expected ownership refusal, its name is not reused, and the upcoming fresh-name gates concern other exact names. Preserve and label it as an expected diagnostic failure. Do not use a blanket `reset-failed`, or require every historical private unit to be green before exporting evidence. If its name is ever reused, it needs the same explicit identity, preservation and freshness handling.

**(c) Remaining conditions.** The #104r6 requirements stand: preserve and carry the moved-scratch inventory and verification; require the fresh selftest and both fresh scans to pass without hits/errors; verify capture hashes after scanning; W7 only after the new `A7.exit=0`; verify transferred hashes and file counts; and retain A9's scans of the actual final archive. The earlier real-value PASS cannot substitute for this attempt. No additional blocker to this narrow preparation was found. This does not approve capture quality, capacity, permanent dual capture or production cutover.

The #104r6 preparation was incomplete as retry preparation: it preserved the files and released the claim but left the failed scan target loaded. I should also have caught that omission. The E1 stop worked and no new scan was launched. For the next revision, consolidate retry preparation around exact unit/invocation identities, status preservation and verified name freshness; this is deferred hardening, not a reason to rebuild during this run.

Evidence: `check_unit_clear.py`, `checks.json`, `reviewed_preparation.sh` and `cases/` beside this review.

For the operator: this clears the previous scan's stopped service entry so the same safety scans can run again, while preserving the evidence and leaving production untouched.
