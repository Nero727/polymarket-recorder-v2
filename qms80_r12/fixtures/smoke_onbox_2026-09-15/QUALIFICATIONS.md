# Qualifications to ACCEPTANCE_RECORD_2026-09-15.md (Astra QMS #80 r6) — the record itself is kept verbatim

1. **Capture verification was outstanding when the record was written.** QMS #80 r8 now permits a fresh
   pinned re-run of both checkers on the AWS box, with the 16 launch arguments checked and evidence archived,
   to close this gate. A reviewer's-PC rerun is not required. The gate remains blocking until that rerun passes.
2. **D1 (staging path) accepted** — the staged bytes matched the approved pins; the path is provenance only.
3. **D2 (venv interpreter) accepted** — but the record's claim "interpreter choice does not enter any gated
   artefact" is too strong: the interpreter and its dependencies affect runtime behaviour and belong in provenance.
   To record: `/opt/recorder_v2/venv/bin/python3 --version`, `pip show websocket-client` version (the record says 1.9.0).
4. **Unchanged PIDs / build hash** show that production was not restarted or replaced. They do not show zero resource
   or timing interference from the parallel smoke.
5. **Exit code 120** is a reported nonzero cleanup-related exit. It does not establish the precise cause,
   specifically prove a dying `tee`, or justify describing the exit as clean.
6. **One observed occurrence (2026-07-30)** establishes the defect on that occasion with that wrapper; it does not
   establish "every restart", and the box's current wrapper is a different, unpinned file (pm 100 / depth 999 per pgrep).
7. **The sidecar journal** shows an orderly stop on 2026-07-30 21:52. It does not prove the instance stayed down for the
   whole Jul 31–Aug 11 interval, nor who or what stopped it.
8. **Killed/partial session files** (e.g. a SIGKILLed second instance) are to be preserved and assessed as potentially
   partial — never deleted or labelled "junk".
