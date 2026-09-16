# QMS #80 r11 package inventory

All changed text files are UTF-8, LF, no BOM. Pins were re-derived from disk.
Only proposed_2026-09-15 was modified. Recorder, production unit, capture checker,
fixtures and original acceptance record are unchanged. No source/capture was deleted.
This inventory is new and SHA256SUMS is rewritten; their self-pins are in the final response.
SHA256SUMS includes every package file except itself; older inventories remain historical.
One generated __pycache__/onbox_gate.cpython-312.pyc was removed from the transfer package.

| File | LF lines | SHA256 |
|---|---:|---|
| `onbox_gate.py` | 606 | `cafcebf9a86ca6fa7e127078b06dbbcb4efb4f375b2373e7d17e98046c4b0a82` |
| `test_onbox_gate_properties.py` | 337 | `f43a8afbdb77d176a0676e901832acfcc2bf9cf74174ccb8e92cb5c617a77f7f` |
| `ONBOX_ACCEPTANCE_PROCEDURE.md` | 367 | `71d8458e5bd2b9b3a6fab9d992bfff1b8064435c7690f88a11da4047e7df66d8` |
| `README_pm_trade_patch.md` | 91 | `2cae53c249ee299734c896bf589f2ece2f02f9e03814b271e029a53491b5ec2d` |
| `AWS_HANDOFF.txt` | 67 | `6a205d2f91518f6a2788896ef289240c7c95cd9d4368b5ce03518696f21cf367` |

Verification: 117 pure tests passed, including the actual copied on-box T1 property
and tape evidence. The subprocess guard forbids command execution. Absent/empty/unexpected
shapes cover all 31 requested properties. bash -n passed; py_compile passed for driver,
property tests, proposed recorder and smoke checker. Complete manifest coverage and
every checksum were recomputed after generation, including the copied on-box evidence.
No AWS/systemd/Dune operation occurred here. The fresh five-case on-box run remains
required before cutover; the reported passed capture recheck is reusable.
