# QMS #80 r8 file inventory

All listed files are LF without BOM. SHA256 covers their exact bytes (therefore also canonical LF).
Only files inside proposed_2026-09-15 were authored. No production or study file was changed.
The checksum file SHA256SUMS and this inventory are also new; their own pins are in the final handover.
No existing file was deleted. The two previously withdrawn wrapper files remain absent.

| File | Change | LF lines | SHA256 |
|---|---|---:|---|
| `AWS_HANDOFF.txt` | created | 46 | `0e996b8534541976bc5de449e35aae0c464a07990b29dbd0167a2b1859299b52` |
| `ONBOX_ACCEPTANCE_PROCEDURE.md` | rewritten | 250 | `02ba92cdaef9729b3543e0037c96581fbe147e70ee9d5f7afd24981d084e4054` |
| `README_pm_trade_patch.md` | rewritten | 55 | `efb2b69411e2257477b0ba26a6398e0fdcc5b1783ba611b18cb0c10e6b80cca8` |
| `fixtures/smoke_onbox_2026-09-15/QUALIFICATIONS.md` | rewritten | 19 | `ac28b992c8180f1c0ea1947be2b851e4d5911a3672cff328dc64bfe1552e1a08` |
| `onbox_gate.py` | created | 416 | `2cefb9bb154995e8c3b2e4906f37b9392382b7c98bec8bc6fbd168ec00d48664` |
| `onbox_unit_tests.sh` | rewritten | 5 | `7a992daca8228db610c207e4804b8841bbb6c903ba4ae27ad23f8a600b074822` |
| `recorder_v3.service` | rewritten | 37 | `6d871d69d1cec42aed0162a0edce7d41e0ed75f288800b5d97c2527e92bac5da` |

The recorder build, patch, smoke checker, negative/replay tests, sidecar proposal,
raw fixtures and verbatim on-box acceptance record retain their prior bytes.
Local validation: bash -n entry point and py_compile driver/recorder/checker passed.
Linux systemd tests and cutover have not run on this Windows PC.
