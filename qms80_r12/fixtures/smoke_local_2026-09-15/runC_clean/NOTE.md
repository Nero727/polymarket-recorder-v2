# Run C — local smoke 2026-09-15 16:40:35–17:05:35 UTC — the acceptance evidence for this PC

Patched recorder (= recorder_v3_proposed.py, sha256 7ecf436b…) run directly (no shim; the PC clock had
been NTP-corrected, offset 0.2 s) with the exact AWS production arguments:
  --depth-n 999 --spot-throttle-ms 50 --pm-throttle-ms 100 --book-keepalive-s 1 --staleness-s 30 --gzip-rotate
  --duration-s 1500 --drop-test-s 420
Windows 1789489800 / 1789490700 / 1789491600 (boundaries 16:45 and 17:00 crossed); drop test at 16:47:35.
verify_capture.py: acceptance_1_sub_second PASS, acceptance_2_reconnect PASS (3 forced, 3 observed),
acceptance_3_rollover PASS (3 windows, 2 boundaries, max active m15 gap 1.242 s ≤ 2.0 s); exit code 0
as always — the booleans were read individually.
smoke_check_pm_trade.py: 13/13 PASS — schema 3 + ntp block; 3 feed_start with tokens_up_dn == subscribed
pair; 761 PM_TRADE rows valid, 761/761 with tx hash, 0 inv; 0 rejects; window_reap counters exact for both
reaped windows (logged 31 and 491); 50/50 heartbeats carry trades; 27,423 PM_BOOK rows with the v2 key set;
drop test + reconnects seen; no malformed lines; wall-minus-mono range 0.561 s, no step.
Caveat: this PC's connection, not the box's — 47.8 MB / 25 min here says nothing about the box's disk rate.
