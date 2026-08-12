# INSTRUCTIONS — deploy & run recorder_v2 on a fresh box

`recorder_v2` is a self-contained, event-driven sub-second market recorder: it captures the
Polymarket m15 BTC up/down **order book** (both legs) + **BTC spot** (Binance + Coinbase) over
websockets into a rotating JSONL log, and resamples that log to the legacy
`market_data_BTC_*.csv` grid the analysis scripts already read.

**This whole folder is everything it needs.** Copy `v10/recorder_v2/` to the box and follow the
steps below. There are **no API keys or credentials** — it reads only PUBLIC market + spot
websockets (no auth, places no orders).

Contents:
```
recorder.py               the recorder
resample_to_legacy.py     event log -> 57-col legacy CSV
verify_capture.py         acceptance / health evidence from a capture
requirements.txt          the one dependency (websocket-client)
run_recorder.sh           Linux supervisor (auto-restart)         }  restart mechanism:
recorder_v2.service       Linux systemd unit                      }  pick your OS
run_recorder.ps1          Windows supervisor (auto-restart)       }
install_scheduled_task.ps1 Windows Scheduled Task installer        }
RUNBOOK.md                operations reference (monitor/stop/traps/disk)
ACCEPTANCE_REPORT.md      the validation evidence (all 6 criteria PASS)
INSTRUCTIONS.md           this file
```

---

## 0. Prerequisites (any OS)
- **Python 3.9+**  (`python3 --version`)
- Install the one dependency:
  ```
  python3 -m pip install -r requirements.txt
  ```
- Outbound HTTPS/WSS to: `ws-subscriptions-clob.polymarket.com`, `stream.binance.com:9443`,
  `ws-feed.exchange.coinbase.com`, `gamma-api.polymarket.com`.
- Recommended: NTP time sync on (`timedatectl` on Linux) — the recorder records its sync status
  in each session header for provenance.

---

## 1. Smoke test first (30–60 s, any OS)
Confirm the box can reach all three feeds and capture before you daemonize:
```
python3 recorder.py --out-dir ./_smoke --duration-s 45 --drop-test-s 25
python3 verify_capture.py --in "./_smoke/recorder_*.jsonl"
```
Expect `acceptance_1_sub_second: PASS` (Binance p50 < 150 ms) and, from the drop-test,
`acceptance_2_reconnect: PASS`. Then delete `./_smoke`.

---

## 2A. Production on Linux / AWS  (recommended — systemd)
This is the ≥7-day unattended path.
```bash
# put the folder somewhere stable and make the launcher executable
sudo mkdir -p /opt/recorder_v2 && sudo cp -r ./* /opt/recorder_v2/
sudo chmod +x /opt/recorder_v2/run_recorder.sh
sudo mkdir -p /var/lib/polybot_recorder            # capture lands here (NOT a synced folder)

# edit the unit: set User= and WorkingDirectory= (two lines marked EDIT ME)
sudo cp /opt/recorder_v2/recorder_v2.service /etc/systemd/system/recorder_v2.service
sudo nano /etc/systemd/system/recorder_v2.service

sudo systemctl daemon-reload
sudo systemctl enable --now recorder_v2            # start now + at every boot
```
Two resilience layers: **systemd** (survives reboots, restarts the service) wraps the
**supervisor** (`run_recorder.sh`, restarts `recorder.py` on any crash with capped backoff).

Monitor / stop:
```bash
systemctl status recorder_v2
journalctl -u recorder_v2 -f                        # live log (heartbeats every 30 s)
ls -lh /var/lib/polybot_recorder/raw               # the capture files
sudo systemctl stop recorder_v2                     # stop now
sudo systemctl disable recorder_v2                  # stop starting at boot
```

Run by hand instead of systemd (foreground, still auto-restarts):
```bash
REC_OUT_DIR=/var/lib/polybot_recorder/raw ./run_recorder.sh
```

## 2B. Production on Windows  (Scheduled Task)
From an **elevated** PowerShell:
```powershell
.\install_scheduled_task.ps1                 # registers "PolyBotRecorderV2" (SYSTEM, boot + logon)
Start-ScheduledTask -TaskName PolyBotRecorderV2
```
Monitor / stop:
```powershell
Get-ScheduledTask -TaskName PolyBotRecorderV2 | Get-ScheduledTaskInfo
Get-Content (Get-ChildItem C:\polybot_recorder\raw\*.jsonl | Sort LastWriteTime | Select -Last 1) -Tail 40
Stop-ScheduledTask -TaskName PolyBotRecorderV2
.\install_scheduled_task.ps1 -Uninstall
```
Or without the task, just the supervisor: `powershell -ExecutionPolicy Bypass -File .\run_recorder.ps1`.

---

## 3. Turn captures into the legacy analysis grid
Run any time (does not disturb the live recorder). Produces the exact 57-column
`market_data_BTC_*.csv` the `v10/analysis/simcal/*` scripts read:
```bash
python3 resample_to_legacy.py \
  --in "/var/lib/polybot_recorder/raw/recorder_*_20260706.jsonl*" \
  --out market_data_BTC_v2_20260706.csv --grid-ms 500
```
- `--grid-ms` = sample interval (500 ms default; 250/100 for finer structure).
- Handles `.jsonl` and gzipped `.jsonl.gz`. h1/d1 columns are emitted empty (not tracked);
  fv columns blank by default (`--fv-vol-bps V` for an approximate model — see RUNBOOK).

---

## 4. Where files land & disk budget
- **Raw event log:** `<out-dir>/recorder_<sessionid>_<YYYYMMDD>.jsonl`, one file per UTC day
  (gzipped on rollover with `--gzip-rotate`). Default out-dir: `/var/lib/polybot_recorder/raw`
  (Linux) or `C:\polybot_recorder\raw` (Windows). **Keep it off any cloud-synced folder**
  (OneDrive/Drive) — sync contention corrupts long-running appends.
- **Disk:** ~880 MB/day ungzipped at the production profile → **~90–110 MB/day gzipped**
  (well under the old recorder's ~950 MB/day). See ACCEPTANCE_REPORT.md / RUNBOOK.md.

---

## 5. Config knobs (all optional; production defaults baked into the launchers)
| flag | default | purpose |
|---|---|---|
| `--out-dir` | OS-specific | raw event-log directory (keep off synced folders) |
| `--span-min` | 15 | primary window cadence (minutes) |
| `--also-m5` | off | ALSO capture the 5-min market |
| `--depth-n` | 15 | book depth levels per side to log |
| `--pm-throttle-ms` | 0 | min ms between logged book lines per leg (launchers use 120) |
| `--spot-throttle-ms` | 0 | min ms between logged spot events per source (launchers use 50) |
| `--book-keepalive-s` | 1.0 | re-log current book when a leg is idle > this (coverage cadence) |
| `--staleness-s` | 30 | silent-drop trap: reconnect after this much book silence |
| `--gzip-rotate` | off | gzip each day's file on UTC rollover (launchers enable) |
| `--duration-s` | 0 | stop after N s (0 = run forever) |
| `--drop-test-s` | 0 | force one reconnect on every feed at N s (for the #2 drill) |

---

## 6. Troubleshooting
- `ModuleNotFoundError: websocket` → `pip install -r requirements.txt` (package is
  `websocket-client`, imported as `websocket`).
- `discovery_miss` repeating → Gamma slow, or no open m15 window right now; it retries and spot
  capture is unaffected. Check a `heartbeat` line for the live `m15_feeds`.
- A feed shows `connected:false` for long → that venue's network path is down; it auto-reconnects
  with backoff. Binance/Coinbase/Polymarket are independent, so one outage doesn't sink the others.
- Disk filling too fast → raise `--pm-throttle-ms`/`--spot-throttle-ms`, lower `--depth-n`, ensure
  `--gzip-rotate` is on.
- Full operational detail (schema, monitoring, known traps) → **RUNBOOK.md**.
