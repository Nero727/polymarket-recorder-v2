# Run A — local smoke 2026-09-15 16:18–16:43 UTC (recorded stamps) — INVALID as acceptance evidence

Patched recorder (recorder_v3_proposed.py) with the AWS production arguments, run on the local PC
through a shim adding the NTP-measured +315.77 s to time.time() (the PC clock was 315.8 s slow,
W32Time disabled). During the run the operator fixed the OS clock: at recorded 16:29:02.566 the wall
clock stepped +315.78 s while monotonic time did not (wall-minus-mono range 315.784 s). Consequences
visible on the tape: the drop test fired at 657 s instead of 420 s, the next window was prefetched
and opened ~5 min early, and window 1789488900 was reaped ~5 min before its real end (its last
PM_BOOK/PM_TRADE rows are missing). verify_capture: acceptance_1 PASS, acceptance_2 PASS,
acceptance_3 FAIL (315.874 s "gap" = the clock step). smoke_check: every PM_TRADE assertion PASS
(599 trades, 599 with tx, counters exact, PM_BOOK key set unchanged) and `no_wall_clock_step` FAIL.
Kept as the negative fixture for the clock-step check. The clean run is Run C.
