<#
run_recorder.ps1 — supervised launcher for recorder_v2 (T1_RECORDER_V2).

Runs recorder.py with the multi-day production profile and RESTARTS it if it ever
exits (crash / network death / OS hiccup), with capped backoff. This is the
restart mechanism the Scheduled Task invokes at boot (install_scheduled_task.ps1),
and is also fine to run by hand in a terminal.

Production profile (tuned for a >=7-day unattended run — see RUNBOOK.md disk budget):
  --pm-throttle-ms 120   coalesce deep-ladder book churn (state stays current)
  --spot-throttle-ms 50  cap Binance's ~36 msg/s to ~20/s (still sub-second)
  --depth-n 10           top-10 book depth per side
  --gzip-rotate          gzip each UTC day's file on rollover
  --staleness-s 30       silent-drop trap: reconnect after 30s of book silence

Stop: Ctrl-C here, or `schtasks /End /TN PolyBotRecorderV2`, or Stop-ScheduledTask.
#>
param(
    [string]$OutDir   = $env:REC_OUT_DIR,
    [string]$Python   = "python",
    [switch]$AlsoM5,
    [int]$PmThrottleMs   = 120,
    [int]$SpotThrottleMs = 50,
    [int]$DepthN         = 10,
    [int]$StalenessS     = 30,
    [int]$MaxRestarts    = 0        # 0 = unlimited
)

$ErrorActionPreference = "Stop"
$here = Split-Path -Parent $MyInvocation.MyCommand.Path
if ([string]::IsNullOrWhiteSpace($OutDir)) { $OutDir = "C:\polybot_recorder\raw" }
$logDir = "C:\polybot_recorder\supervisor"
New-Item -ItemType Directory -Force -Path $OutDir  | Out-Null
New-Item -ItemType Directory -Force -Path $logDir  | Out-Null

$argsList = @(
    (Join-Path $here "recorder.py"),
    "--out-dir", $OutDir,
    "--pm-throttle-ms", $PmThrottleMs,
    "--spot-throttle-ms", $SpotThrottleMs,
    "--depth-n", $DepthN,
    "--staleness-s", $StalenessS,
    "--gzip-rotate"
)
if ($AlsoM5) { $argsList += "--also-m5" }

$restart = 0
$backoff = 2
while ($true) {
    $stamp = Get-Date -Format "yyyyMMdd_HHmmss"
    $superLog = Join-Path $logDir "supervisor_$stamp.log"
    "$(Get-Date -Format o)  starting recorder: $Python $($argsList -join ' ')" | Tee-Object -FilePath $superLog -Append | Out-Host

    # Inherit console so recorder's stdout/heartbeat is visible; child WS threads are daemon.
    & $Python @argsList 2>&1 | Tee-Object -FilePath $superLog -Append
    $code = $LASTEXITCODE

    "$(Get-Date -Format o)  recorder exited code=$code (restart #$restart)" | Tee-Object -FilePath $superLog -Append | Out-Host
    $restart++
    if ($MaxRestarts -gt 0 -and $restart -gt $MaxRestarts) {
        "$(Get-Date -Format o)  MaxRestarts=$MaxRestarts reached; supervisor stopping." | Tee-Object -FilePath $superLog -Append | Out-Host
        break
    }
    Start-Sleep -Seconds $backoff
    $backoff = [Math]::Min($backoff * 2, 60)   # capped exponential backoff
}
