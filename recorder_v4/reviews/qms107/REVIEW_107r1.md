QMS #107 / #107r1 — production-start ruling

Model: **gpt-6-astra**, confirmed by the CLI header. No AWS access or changes to reviewed files.

**Verdict: REVISE the deployment wrappers. Two reproduced safety/data-corruption paths remain. No recorder rebuild or repeat of Phase A is requested. The operator's decision to start with the known research qualifications is respected.**

All eight #107r1 hashes and all sixteen recorder-package pins match. Eleven local fixtures exercised the revised wrappers with mocked services and a local stand-in for Drive; no real service or remote was contacted.

| Ruling | File / evidence | Finding and smallest repair |
|---|---|---|
| REPAIRED | `rollback_prod.sh`; `rollback_failed_disable_active` | Failed stop with the recorder still active now exits 1 and leaves the watchdog alone. |
| REPAIRED | `rv4prod_watch.py`; four disk-state fixtures | At 1.0 GB free, active and failed-query cases attempt the stop; known inactive/failed cases do not. |
| REPAIRED | `sync_task7.sh`; three gzip fixtures | Valid gzip is copied; truncated gzip without a source is refused; truncated gzip beside its intact source produces a valid source snapshot. |
| **B1 — BLOCK** | `rollback_prod.sh:9`; `rollback_failed_disable_inactive` | `disable --now` can fail while the unit is already inactive. The script then disables the watchdog and records rollback success without establishing that boot enablement was removed. Require that command to succeed, and verify disabled + stopped before disabling the watchdog. |
| **B2 — BLOCK** | `sync_task7.sh:49,54,60,65`; `sync_copy_ENOSPC`, `sync_snapshot_ENOSPC` | A failed staging copy leaves a truncated gzip in `$SNAP`; the trades file makes the batch upload run, replacing a valid remote gzip with the truncated file. A failed snapshot instead uploads partial plain JSON. Both scripts exit 0. Abort before upload on **every** staging/read/compression failure, validate staged artifacts, and propagate upload failure. Protect temporary-space headroom as described below. |

**(a) Safety otherwise.** The dedicated UID, credential EnvironmentFile, read-only package bind, hidden home/proc paths, two explicit writable capture paths and memory/swap limits retain the Phase-A containment. I found no added trading/cancellation path or credential-output path. Single PM capture and the `dev` namespace are appropriate to the operator's decision. Normal scheduling priority is a capacity observation to track, not a new blocker.

**(b) Disk.** Stop-only is correct; do not delete evidence automatically. An explicit systemd stop suppresses `Restart=always`. [systemd 255 documentation](https://raw.githubusercontent.com/systemd/systemd/v255/man/systemd.service.xml).

**1.5 GB is an emergency trigger, not a guarantee that root cannot fill.** The timer has polling delay, shutdown needs space, and the sync job currently creates an additional uncompressed snapshot before compression. B2 must also bound that allocation: check available space before staging against a conservative worst-case output budget, preserve a shutdown reserve, and serialize overlapping sync runs. Prefer streaming the fixed prefix into gzip so the large uncompressed temporary copy disappears. If headroom is insufficient, refuse that sync attempt visibly and retain the originals. Do not count on stopping v4 to stop cron or the sidecar. A 3 GB staging reserve is a reasonable conservative starting floor on this box; it is not a measured worst-case guarantee.

For the supervised initial start, recheck the existing **5 GB minimum immediately before starting**, and verify the timer is active with a fresh successful health record. Before relying on unattended boot/restart, add a start-space condition so a subsequent launch cannot bypass the disk check; an `ExecCondition` exiting 1 skips startup without an automatic restart loop in systemd 255. [systemd implementation](https://raw.githubusercontent.com/systemd/systemd/v255/src/core/service.c). Alternatively defer both boot enablement and automatic restart, allowing only supervised starts with the space check. The proposed three-day runway is an extrapolation, not an operating promise.

**(c) Legacy location.** Keep `raw_v4`: it prevents v4 from writing v2's files and preserves readable legacy exports without opening the private raw tree. The additional sync input is acceptable once B2 is fixed. Do not move it back. Correct the existing claim that `rclone copy` never overwrites different content: it updates changed objects, which is how growing partial snapshots advance. Do not blindly add `--immutable`, which would prevent those updates. [rclone copy documentation](https://rclone.org/commands/rclone_copy/). These mutable legacy snapshots are not a hash-pinned raw archive.

**(d) Before start / non-blocking qualifications.**

- Require `verify.exit = 0`: the installer currently records `systemd-analyze verify` failure but proceeds. Move the current sync-hash preflight before enablement and enable the recorder only after all installation steps succeed; retain a failure record rather than announcing successful installation.
- `check_prod.py` is a manual diagnostic summary, not an acceptance validator. It does not independently enumerate expected missing windows. During gzip finalization it can see both a `.part` and its `.gz`, or a file can disappear during reading. Do not treat duplicated counts, a read race or an empty absent-window list as a capture verdict; rerun after rotation stabilizes and inspect the expected full windows explicitly. The partial window at initial startup is not required to have been subscribed before its start.
- Carry forward the existing G5 exclusions, strict G10 failures, timestamp tails and incomplete settlement reconciliation as qualifications. They are not being converted into new blockers under this dispatch's stopping rule. Continue the operator's +35/+65-minute checks and observation; Phase-B sync/pruning remains outside this ruling.

`required_changes.json` specifies the narrow repairs and execution requirements. Preserve new pins and prove B1/B2 with the same failure fixtures; a fresh full-package audit is unnecessary. Evidence: `check_review_r1.py`, `latest_checks.json`, and its referenced fixture directory. The earlier unfinished harness hit a Windows path-separator assertion in its mock; the completed harness corrects that mock, not production code. The shell fixtures emulate Ubuntu's `cp --update=none` using Git Bash's no-clobber copy; systemd and rclone behavior were stubbed, so this is not an on-box test.

For the operator: the recorder itself can follow your start-and-observe plan, but the rollback and Drive-copy failure handling need these small repairs first so a disk problem cannot disable protection or publish damaged data.
