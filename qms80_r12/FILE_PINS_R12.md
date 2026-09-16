# FILE_PINS_R12.md — changed-file inventory for QMS #80 r12

Astra authored the r12 content. This inventory and the regenerated SHA256SUMS were produced
mechanically by Fable on 2026-09-16 after Astra's reply was cut off by a Codex usage limit
before it could emit them; no ruling, procedure or code text was altered by that step, except
two stale references in AWS_HANDOFF.txt (test count 117 -> 119, FILE_PINS_R11.md -> R12) and the
same inventory filename in README_pm_trade_patch.md, corrected so the box is not sent to a
nonexistent file or a wrong count. Canonical-LF sha256 and LF line counts.

| File | LF lines | SHA256 |
|---|---:|---|
| `ONBOX_ACCEPTANCE_PROCEDURE.md` | 430 | `198a80360b17cf1270aba79a8860f6694519737cd69f0dd46f53b420cec426d4` |
| `onbox_gate.py` | 618 | `c2b73e677ef727f565661fce622e2b6ec4d90f1bdf890e8d6c69658151344a2f` |
| `test_onbox_gate_properties.py` | 348 | `312bae0bb04d06fa8f8712deaab9fbb74439efb3bfcbeb8c2e6d26632e670727` |
| `AWS_HANDOFF.txt` | 67 | `0259bd61447621fe5eb5263b44f8de7a2c62b7192f127bcb8e38764a2ff035ad` |
| `README_pm_trade_patch.md` | 91 | `ecd168769084f507f9aca84a60c687d099d2472eb0a4dccb2cda040e440f6974` |

Property suite: 119 tests, PASS on this PC (pure fixtures, no systemd).
Unchanged and still pinned: recorder_v3_proposed.py 7ecf436b..., recorder_v3.service 6d871d69...,
smoke_check_pm_trade.py c90de12e..., production recorder.py da118e1c... (untouched).
