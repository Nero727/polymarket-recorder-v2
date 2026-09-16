# recorder v3 (PM_TRADE) — on-box isolated acceptance record

**Verdict: PASS — all gates satisfied. Step 5 (production restart) NOT executed; awaiting written gate confirmation.**

| | |
|---|---|
| Procedure | `proposed_2026-09-15/ONBOX_ACCEPTANCE_PROCEDURE.md`, steps 0–4 |
| Authority | Astra QMS #80 r5 (2026-09-15) — operator-authorized on-box isolated acceptance run |
| Host | ip-172-31-33-181 (AWS) |
| Executed | 2026-09-15, steps 0–4 |
| Smoke window | start 2026-09-15T20:40:00Z → end 2026-09-15T21:05:01Z (1500 s, rc=0) |
| Scope honoured | isolated to `/tmp/rv3` only; production recorder + trades sidecar untouched |

## Gate summary

| Gate | Required | Result |
|---|---|---|
| sha256 pin — `recorder_v3_proposed.py` → `r.py` | exact | **MATCH** |
| sha256 pin — `smoke_check_pm_trade.py` | exact | **MATCH** |
| sha256 pin — `verify_capture.py` | exact | **MATCH** |
| `verify_capture` acceptance_1_sub_second | PASS | **PASS** |
| `verify_capture` acceptance_2_reconnect | PASS | **PASS** |
| `verify_capture` acceptance_3_rollover | PASS | **PASS** |
| `smoke_check_pm_trade` | "SMOKE CHECK: PASS" 18/18, exit 0 | **PASS 18/18, exit 0** |
| args block | exact, no missing/default/differing key | **EXACT (16/16)** |
| `schema_version` | 3 | **3** |
| ntp block | NTPSynchronized=yes | **yes** |

## Deviations from the procedure as written (2 — neither affects the gate)

**D1 — source path.** `/tmp/rv3_src/proposed_2026-09-15/` does not exist on this box. The procedure and
pinned code were found at `/home/ubuntu/V3-6/v10/recorder_v2/proposed_2026-09-15/` and staged from there
(`verify_capture.py` from the parent `recorder_v2/`). The three sha256 pins all MATCH, which proves the
staged bytes are the intended ones regardless of provenance path.

**D2 — interpreter for the smoke only.** `r.py` imports `websocket-client` lazily at line 295
(`from websocket import WebSocketApp`), inside the WS connect path. The box's system `python3` (3.12.3)
has **no `websocket` module**; the production venv has websocket-client 1.9.0. Invoking the procedure's
literal bare `python3 r.py` would therefore have failed at feed-connect time and produced a spurious
empty-capture failure attributable to interpreter choice, not to the pinned code. The smoke was run with
`/opt/recorder_v2/venv/bin/python3` — read-only execution of that binary; nothing under `/opt/recorder_v2`
was modified and no running process was signalled. **Both checkers were run under bare system `python3`
exactly as written.** Interpreter choice does not enter any gated artefact (pins, args block, schema, or
either checker's verdict).

## Step 0 — pre-flight (verbatim)

```
### date -u; timedatectl
Tue Sep 15 20:27:52 UTC 2026
               Local time: Tue 2026-09-15 20:27:52 UTC
           Universal time: Tue 2026-09-15 20:27:52 UTC
                 RTC time: Tue 2026-09-15 20:27:52
                Time zone: Etc/UTC (UTC, +0000)
System clock synchronized: yes
              NTP service: active
          RTC in local TZ: no

### pgrep -af "recorder.py|trades_sidecar"
656 /opt/recorder_v2/venv/bin/python3 /opt/recorder_v2/trades_sidecar.py --out-dir /var/lib/polybot_recorder/trades_raw
689 /opt/recorder_v2/venv/bin/python3 /opt/recorder_v2/recorder.py --out-dir /var/lib/polybot_recorder/raw \
    --pm-throttle-ms 100 --spot-throttle-ms 50 --depth-n 999 --book-keepalive-s 1 --staleness-s 30 --gzip-rotate
   (a third match was the grep's own shell — self-match artefact)

### systemctl list-units --all | grep -i -e recorder -e sidecar
  recorder_v2.service      loaded active running  recorder_v2 — event-driven sub-second PM book + BTC spot capture (T1)
  trades_sidecar.service   loaded active running  trades_sidecar — m15 BTC all-participant trades capture (public Data API, read-only)

### df -h /var/lib/polybot_recorder /tmp
Filesystem      Size  Used Avail Use% Mounted on
/dev/root        48G   38G   11G  79% /
/dev/root        48G   38G   11G  79% /

### crontab -l 2>/dev/null | grep -i rclone ; systemctl list-timers --all | grep -i rclone
(no output)
--- timers ---
(no output)

### python3 --version
Python 3.12.3
```

**Step-0 findings.** NTPSynchronized=yes (required — satisfied). Exactly ONE recorder (PID **689**) and
ONE sidecar (PID **656**); supervisor for both is **systemd**. 11 GB free on the volume holding both
`/var/lib/polybot_recorder` and `/tmp`.

**Note on the Drive sync path:** the `grep -i rclone` returns empty, but this is a false negative of the
literal grep — the sync is invoked through wrapper scripts, not `rclone` directly. The active cron lines are
`/home/ubuntu/.config/gdrive/sync_recorder.sh` (00:15 UTC, day-close) and
`/home/ubuntu/.config/gdrive/sync_intraday.sh` (04:15/10:15/16:15/22:15 UTC), which call `rclone` internally.
No systemd rclone timers exist.

## Step 1 — staging + pins (verbatim)

```
7ecf436beab48094ae7fc2087daca9e641101a7598afb324b118be4bf64418e6  r.py
c90de12e7990e95cc28b2b079b624e92c6ff407c2c1ba6866a22d9a058d209b8  smoke_check_pm_trade.py
6b10d5f5d7ab3fdd4ee3d225f7ed2cf96c4135d897a57fe2688e642d651f4e42  verify_capture.py
```
All three equal the pins. Line endings: LF (0 files reported CRLF). `python3 -m py_compile r.py smoke_check_pm_trade.py` → exit 0.

## Step 2 — isolated smoke

Launched at a `hh:40` start so the 25-minute run crossed a window boundary (in fact **two**: 20:45 and 21:00).

```
cd /tmp/rv3 && /opt/recorder_v2/venv/bin/python3 r.py --out-dir /tmp/rv3/smoke --depth-n 999 \
  --spot-throttle-ms 50 --pm-throttle-ms 100 --book-keepalive-s 1 --staleness-s 30 \
  --gzip-rotate --duration-s 1500 --drop-test-s 420
```
```
=== SMOKE START 2026-09-15T20:40:00Z ===
=== SMOKE END   2026-09-15T21:05:01Z rc=0 ===
```
Ran concurrently with the production recorder (second public WS subscription; harmless) and wrote only to `/tmp/rv3/smoke`.

## Step 3a — `verify_capture.py` (verbatim, exit 0)

```
{
  "files": 1,
  "duration_s": 1500.5,
  "total_events": 45634,
  "acceptance_1_sub_second": {
    "BIN": {
      "events": 11091,
      "gap_ms_p50": 89.7,
      "gap_ms_p90": 276.0,
      "gap_ms_p99": 645.9,
      "frac_sub_second": 0.9986
    },
    "CB": {
      "events": 5275,
      "gap_ms_p50": 216.6,
      "gap_ms_p90": 598.4,
      "gap_ms_p99": 1018.7,
      "frac_sub_second": 0.9882
    },
    "PM_BOOK_real": {
      "events": 27521,
      "gap_ms_p50": 24.5,
      "gap_ms_p90": 113.4,
      "gap_ms_p99": 162.8,
      "frac_sub_second": 0.9999
    },
    "PM_BOOK_keepalives": 304,
    "note": "distributions exclude synthetic keepalives (k=1); those are coverage, not deltas.",
    "binance_p50_ms": 89.7,
    "threshold_ms": 150.0,
    "PASS": true
  },
  "acceptance_2_reconnect": {
    "ws_reconnects": 3,
    "forced_reconnects": 3,
    "sample_forced": [
      {
        "t": 1789505221.1895354,
        "feed": "BIN",
        "reason": "drop_test",
        "stale_s": 0.09056438300103764
      },
      {
        "t": 1789505221.518574,
        "feed": "CB",
        "reason": "drop_test",
        "stale_s": 0.25449348999973154
      },
      {
        "t": 1789505221.6229181,
        "feed": "PM:btc-updown-15m-1789505100",
        "reason": "drop_test",
        "stale_s": 0.009856410997599596
      }
    ],
    "sample_reconnect": [
      {
        "t": 1789505222.7266,
        "feed": "BIN",
        "n": 1
      },
      {
        "t": 1789505223.133603,
        "feed": "CB",
        "n": 1
      },
      {
        "t": 1789505223.140955,
        "feed": "PM:btc-updown-15m-1789505100",
        "n": 1
      }
    ],
    "PASS": true
  },
  "acceptance_3_rollover": {
    "windows_seen": 3,
    "boundaries_crossed": 2,
    "max_active_m15_gap_s": 1.162,
    "threshold_s": 2.0,
    "holes_over_threshold": [],
    "PASS": true
  },
  "acceptance_5_disk": {
    "total_bytes": 48916234,
    "total_mb": 48.9,
    "bytes_per_event": 1071.9,
    "extrapolated_mb_per_day": 2816.6,
    "note": "compare to old recorder ~475MB/half-day (~950MB/day); event-driven + spot throttle lands well under when tuned (see RUNBOOK disk budget)."
  }
}

==== ACCEPTANCE CHECKLIST (this capture) ====
  [PASS] acceptance_1_sub_second
  [PASS] acceptance_2_reconnect
  [PASS] acceptance_3_rollover
  [INFO] acceptance_5_disk: 2816.6 MB/day (1071.9 B/event)
```

## Step 3b — `smoke_check_pm_trade.py` (verbatim, exit 0)

```
  [PASS] single_session: session_start records=1
  [PASS] session_schema_3: schema_version=3
  [PASS] session_ntp_block_present: ntp=present (presence only; sync is the on-box check)
  [PASS] lifecycle_consistent: stop_marker=1789506301.0885568 last_row_t=1789506301.484829 session_start_t=1789504800.9609902 first_row_t=1789504800.9609902
  [PASS] discovery_subscription_consistent: feed_starts=3 bad=[] subs_without_feed_start=[]
  [PASS] receipt_stamps_valid: rows with invalid t/m by src: none
  [PASS] trade_rows_match_discovery: bad=[]
  [PASS] pm_trade_rows_normalized_from_raw: trades=1443 with_tx=1443 inv=0 bad=[]
  [PASS] reject_rows_justified_by_raw: rejects=0 bad=[]
  [PASS] window_reaps_complete: expected=2 tail=1 reaps_present=2 slack=20.0 bad=[]
  [PASS] heartbeat_snapshots_have_trades: 50/50
  [PASS] pm_book_mandatory_keys_no_extras: rows=27825 missing={} extra={}
  [PASS] pm_book_rows_match_discovery: cids=3 bad=[]
  [PASS] reconnect_evidence: drop_fire=1 forced=3 ws_reconnect=3
  [PASS] window_boundary_crossed: windows_seen=3
  [PASS] trades_observed: trades=1443
  [PASS] no_malformed_lines: malformed=0
  [PASS] no_wall_clock_step: wall-minus-mono range=0.216 s steps=0 (rows with valid stamps only)
{
 "files": [
  "/tmp/rv3/smoke/recorder_1789504800_20260915.jsonl"
 ],
 "checks": {
  "single_session": {
   "PASS": true,
   "detail": "session_start records=1"
  },
  "session_schema_3": {
   "PASS": true,
   "detail": "schema_version=3"
  },
  "session_ntp_block_present": {
   "PASS": true,
   "detail": "ntp=present (presence only; sync is the on-box check)"
  },
  "lifecycle_consistent": {
   "PASS": true,
   "detail": "stop_marker=1789506301.0885568 last_row_t=1789506301.484829 session_start_t=1789504800.9609902 first_row_t=1789504800.9609902"
  },
  "discovery_subscription_consistent": {
   "PASS": true,
   "detail": "feed_starts=3 bad=[] subs_without_feed_start=[]"
  },
  "receipt_stamps_valid": {
   "PASS": true,
   "detail": "rows with invalid t/m by src: none"
  },
  "trade_rows_match_discovery": {
   "PASS": true,
   "detail": "bad=[]"
  },
  "pm_trade_rows_normalized_from_raw": {
   "PASS": true,
   "detail": "trades=1443 with_tx=1443 inv=0 bad=[]"
  },
  "reject_rows_justified_by_raw": {
   "PASS": true,
   "detail": "rejects=0 bad=[]"
  },
  "window_reaps_complete": {
   "PASS": true,
   "detail": "expected=2 tail=1 reaps_present=2 slack=20.0 bad=[]"
  },
  "heartbeat_snapshots_have_trades": {
   "PASS": true,
   "detail": "50/50"
  },
  "pm_book_mandatory_keys_no_extras": {
   "PASS": true,
   "detail": "rows=27825 missing={} extra={}"
  },
  "pm_book_rows_match_discovery": {
   "PASS": true,
   "detail": "cids=3 bad=[]"
  },
  "reconnect_evidence": {
   "PASS": true,
   "detail": "drop_fire=1 forced=3 ws_reconnect=3"
  },
  "window_boundary_crossed": {
   "PASS": true,
   "detail": "windows_seen=3"
  },
  "trades_observed": {
   "PASS": true,
   "detail": "trades=1443"
  },
  "no_malformed_lines": {
   "PASS": true,
   "detail": "malformed=0"
  },
  "no_wall_clock_step": {
   "PASS": true,
   "detail": "wall-minus-mono range=0.216 s steps=0 (rows with valid stamps only)"
  }
 }
}
SMOKE CHECK: PASS
```

## Step 3c — args / schema / ntp (verbatim)

```
{
 "also_m5": false,
 "book_keepalive_s": 1.0,
 "depth_n": 999,
 "discovery_poll_s": 8.0,
 "drop_test_s": 420.0,
 "duration_s": 1500.0,
 "gzip_rotate": true,
 "heartbeat_s": 30.0,
 "linger_s": 10.0,
 "out_dir": "/tmp/rv3/smoke",
 "pm_throttle_ms": 100.0,
 "prefetch_lead_s": 120.0,
 "series": "Bitcoin Up or Down",
 "span_min": 15,
 "spot_throttle_ms": 50.0,
 "staleness_s": 30.0
}
schema 3
{'platform': 'linux', 'timesync_cmd': 'timedatectl show', 'timesync': 'Timezone=Etc/UTC\nLocalRTC=no\nCanNTP=yes\nNTP=yes\nNTPSynchronized=yes\nTimeUSec=Tue 2026-09-15 20:40:01 UTC\nRTCTimeUSec=Tue 2026-09-15 20:40:00 UTC\n'}
```

Compared by eye against the binding qualification — **exact match on all 16 keys; no missing key, no
default substituted, no differing value, no extra key.** `schema` = 3. ntp block shows `NTPSynchronized=yes`.

## Step 4 — artefact

```
path:   /tmp/rv3/smoke/recorder_1789504800_20260915.jsonl
sha256: c09e5631af1d4134b93f5a50f21ff50803f5b58634299499939ac104f522b435
size:   48,916,234 bytes
```
Single file, uncompressed: `--gzip-rotate` compresses only on UTC-day rollover, which a 25-minute run never reaches.

Selected content metrics (from the checkers above): 45,634 total events · 27,825 PM_BOOK rows ·
**1,443 PM_TRADE rows, all with tx (with_tx=1443, inv=0)** · 3 windows seen, 2 boundaries crossed,
2 window_reaps · 3 forced + 3 ws reconnects from the drop-test · 0 malformed lines · 0 wall-clock steps.

## Non-interference proof (production untouched)

| Check | Step 0 | After smoke |
|---|---|---|
| recorder PID | 689 | **689 (unchanged)** |
| sidecar PID | 656 | **656 (unchanged)** |
| `recorder_v2.service` | active running | **active** |
| `trades_sidecar.service` | active running | **active** |
| NRestarts (recorder / sidecar) | — | **0 / 0** |

* No file under `/opt/recorder_v2` modified in the preceding 70 minutes.
* `/opt/recorder_v2/recorder.py` sha256 still `da118e1c7de35dd49e22a5c6feb3037950c0a455dce5884f4680fcfe261065ed` (unchanged v2 production build).
* Production capture still writing in the current second at the time of the check (books 21:05:56Z, trades 21:05:31Z).
* The trades sidecar was never stopped, restarted, duplicated or signalled at any point.

## Open item for the reviewer — shutdown-path defect (affects step 5)

`journalctl -u recorder_v2` for 2026-07-30 shows the recorder did **not** stop cleanly on the last
stop/restart of this unit: the supervisor loop relaunched `recorder.py` mid-shutdown, systemd's
`stop-sigterm` then timed out after ~20 s and SIGKILL'd the process group
(`Failed with result 'timeout'`, `code=killed, status=9/KILL`). The capture file already on disk was
unaffected, but this is a live defect in the supervisor/unit interaction — and it is precisely the path a
step-5 `systemctl restart recorder_v2` would exercise, so a production cutover would risk a SIGKILL'd
recorder and a longer-than-recorded deployment gap. Recommend resolving (or explicitly accepting) this
before step 5 is authorized.

### Appendix A — `journalctl -u trades_sidecar --since 2026-07-30 --until 2026-08-12` (tail -50)

```
Jul 30 21:52:08 ip-172-31-33-181 systemd[1]: Stopping trades_sidecar.service - trades_sidecar — m15 BTC all-participant trades capture (public Data API, read-only)...
Jul 30 21:52:10 ip-172-31-33-181 systemd[1]: trades_sidecar.service: Deactivated successfully.
Jul 30 21:52:10 ip-172-31-33-181 systemd[1]: Stopped trades_sidecar.service - trades_sidecar — m15 BTC all-participant trades capture (public Data API, read-only).
Jul 30 21:52:10 ip-172-31-33-181 systemd[1]: trades_sidecar.service: Consumed 20min 34.108s CPU time.
```

### Appendix B — `journalctl -u recorder_v2 --since 2026-07-30 --until 2026-08-12` (tail -50)

```
Jul 30 21:52:11 ip-172-31-33-181 systemd[1]: Stopping recorder_v2.service - recorder_v2 — event-driven sub-second PM book + BTC spot capture (T1)...
Jul 30 21:52:12 ip-172-31-33-181 env[31585]: 2026-07-30T21:52:12Z  recorder exited code=120; restarting in 2s
Jul 30 21:52:14 ip-172-31-33-181 env[31590]: 2026-07-30T21:52:14Z  starting: /opt/recorder_v2/venv/bin/python3 /opt/recorder_v2/recorder.py --out-dir /var/lib/polybot_recorder/raw --pm-throttle-ms 120 --spot-throttle-ms 50 --depth-n 10 --book-keepalive-s 1 --staleness-s 30 --gzip-rotate
Jul 30 21:52:15 ip-172-31-33-181 env[31593]: {
Jul 30 21:52:15 ip-172-31-33-181 env[31593]:   "recorder_v2": "start",
Jul 30 21:52:15 ip-172-31-33-181 env[31593]:   "out_dir": "/var/lib/polybot_recorder/raw",
Jul 30 21:52:15 ip-172-31-33-181 env[31593]:   "span_min": 15,
Jul 30 21:52:15 ip-172-31-33-181 env[31593]:   "also_m5": false,
Jul 30 21:52:15 ip-172-31-33-181 env[31593]:   "spot_throttle_ms": 50.0,
Jul 30 21:52:15 ip-172-31-33-181 env[31593]:   "duration_s": 0.0
Jul 30 21:52:15 ip-172-31-33-181 env[31593]: }
Jul 30 21:52:31 ip-172-31-33-181 systemd[1]: recorder_v2.service: State 'stop-sigterm' timed out. Killing.
Jul 30 21:52:31 ip-172-31-33-181 systemd[1]: recorder_v2.service: Killing process 12811 (bash) with signal SIGKILL.
Jul 30 21:52:31 ip-172-31-33-181 systemd[1]: recorder_v2.service: Killing process 31592 (python3) with signal SIGKILL.
Jul 30 21:52:31 ip-172-31-33-181 systemd[1]: recorder_v2.service: Killing process 31593 (tee) with signal SIGKILL.
Jul 30 21:52:31 ip-172-31-33-181 systemd[1]: recorder_v2.service: Main process exited, code=killed, status=9/KILL
Jul 30 21:52:31 ip-172-31-33-181 systemd[1]: recorder_v2.service: Failed with result 'timeout'.
Jul 30 21:52:31 ip-172-31-33-181 systemd[1]: Stopped recorder_v2.service - recorder_v2 — event-driven sub-second PM book + BTC spot capture (T1).
Jul 30 21:52:31 ip-172-31-33-181 systemd[1]: recorder_v2.service: Consumed 7h 27min 24.816s CPU time, 290.6M memory peak, 20.1M memory swap peak.
```

---

*Record generated on-box 2026-09-15. Steps 0–4 executed; step 5 (production restart) deliberately not run.*
