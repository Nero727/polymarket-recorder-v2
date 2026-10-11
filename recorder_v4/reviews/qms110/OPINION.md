**Yes—operationally it is running well; event completeness, book correctness and natural-load timing remain unqualified.**

QMS #110, 2026-10-11. Model: **gpt-6-astra**. Read the supplied summaries and sync/recovery source only; no raw-data re-derivation, suite runs, AWS access or reviewed-file edits.

| Rank | Next action | Why |
|---|---|---|
| 1 | Fix the pruning exception below **before the first deletion**; keep uploading. Verify a small restore and plan Drive capacity. | The ordinary hash comparison is sound, but recovery markers must remain local. Available Drive space is only several weeks at the reported rate, shared with other data. |
| 2 | Deploy approved **6f at the next supervised lull**, using #109's stop/verify/install/start procedure; retain the memory baseline. | Growth slowed substantially but continues; reclaim is already active at the cap. This warrants a planned fix, not an emergency kill or an unmeasured cap increase. |
| 3 | Run G5/G10 on preselected production windows and measure natural receive-path delay. | Capturing each market is not proof its book is reconstructible. Qualify memory/latency/storage before permanent dual capture; five short reconnects alone neither establish nor eliminate its research value. |

**Delete-path finding: block unrestricted pruning as currently written, not the recorder or uploads.** Reviewed `recorder_v4/production/sync_rv4raw.sh`, commit `80908eb`, SHA256 `7f1e3e9c0d1db7ad69dbd025645946d7524637b277cc9ab9b3a035f40717aa95`.

- Lines 92–97 select **every** `*.manifest.json`, including failure/recovery markers. `raw_capture.py`'s `_recover_abandoned` skips an original retained `.jsonl.part` only while its normal/failed/recovered manifest exists. Pruning that marker while deliberately retaining the spool makes a later restart recover it again, creating duplicate recovery evidence or publication failures. This is a source-demonstrated future failure path, **not evidence it occurred in this clean run**.
- Minimum correction: keep recovery/failure artifacts and their markers out of automatic pruning; for ordinary chunks require the matching manifest to say `status=complete`, `part_kept=false`, and confirm no corresponding retained spool. Keep a marker whenever a spool depends on it. Until corrected, `DRYRUN=1` preserves uploads while disabling deletions.
- Ordinary-file protection is otherwise reasonable: failed remote listings stop deletion; a missing/different hash keeps the file; legacy gzip with its source still present is excluded. MD5 comparison establishes transfer consistency, not a tested restore. [Official rclone hash/check behavior, checked 2026-10-11](https://rclone.org/commands/rclone_md5sum/).
- Also harden state-snapshot handling: lines 59/62 ignore `cp` failures, so a missing copy can escape JSON validation and the run can report DONE. Make each expected copy fail closed and verify the uploaded snapshot before calling the backup complete. State files remain local, so this is not a demonstrated deletion of their only copy.

**Corrections to the framing:** the available summary is newer than the dispatch: **1,417 active samples through 14:04 UTC, 259 MB anon, 3.8 MB/h over its last 12 hours, 101 registered windows/100 complete**. It still reports zero restarts/OOMs and no missing registry windows. Registry presence does not prove continuous event capture. The five measured reconnect gaps sum to **1.559 s**; that is not an upper bound on missing events or silent losses. `memory.events.max` counts limit encounters; attributing all of them specifically to harmless cache reclaim is stronger than this evidence supports.

The summary's storage-rate calculation is broken: `review24h.py` reads `first_t`/`last_t`, whereas manifests record `first_recv_wall`/`last_recv_wall`; its output says “covering 0.0 h → 0.00 GB/day.” The reported ~1.9 GB/day is a planning estimate, not that script's validated rate. No production G5/G10 or natural-delay result has yet closed the existing quality qualifications.

For the operator: **The recorder has stayed up, covered the expected markets and recovered quickly from brief connection drops, which is encouraging. I would install the approved memory fix soon and check the recorded books before adding more load. Keep uploading, but correct the recovery-marker deletion rule before automatic cleanup starts.**
