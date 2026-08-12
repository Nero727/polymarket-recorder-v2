<#
install_scheduled_task.ps1 — register recorder_v2 as a Windows Scheduled Task that
starts at boot and stays running (the restart mechanism for the >=7-day run).

The task runs run_recorder.ps1, which itself restarts recorder.py on any exit. The
Scheduled Task layer covers reboots and lets the task be managed with schtasks /
Get-ScheduledTask. Two layers of resilience: OS-level (task, survives reboot) and
process-level (supervisor loop, survives crashes).

Run this ONCE from an elevated PowerShell:  .\install_scheduled_task.ps1
Uninstall:                                   .\install_scheduled_task.ps1 -Uninstall
Status:                                       Get-ScheduledTask -TaskName PolyBotRecorderV2
Stop now:                                     Stop-ScheduledTask -TaskName PolyBotRecorderV2
Start now:                                    Start-ScheduledTask  -TaskName PolyBotRecorderV2
#>
param(
    [string]$TaskName = "PolyBotRecorderV2",
    [string]$OutDir   = "C:\polybot_recorder\raw",
    [switch]$AlsoM5,
    [switch]$Uninstall
)

$ErrorActionPreference = "Stop"
$here = Split-Path -Parent $MyInvocation.MyCommand.Path
$runner = Join-Path $here "run_recorder.ps1"

if ($Uninstall) {
    if (Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue) {
        Unregister-ScheduledTask -TaskName $TaskName -Confirm:$false
        Write-Host "Removed scheduled task '$TaskName'."
    } else {
        Write-Host "No scheduled task '$TaskName' found."
    }
    return
}

if (-not (Test-Path $runner)) { throw "runner not found: $runner" }

$psArgs = "-NoProfile -ExecutionPolicy Bypass -File `"$runner`" -OutDir `"$OutDir`""
if ($AlsoM5) { $psArgs += " -AlsoM5" }

$action = New-ScheduledTaskAction -Execute "powershell.exe" -Argument $psArgs -WorkingDirectory $here

# At boot + repeat safety: start at startup AND at logon so it comes up unattended.
$triggers = @(
    (New-ScheduledTaskTrigger -AtStartup),
    (New-ScheduledTaskTrigger -AtLogOn)
)

# Run whether or not the user is logged in; restart if the task itself dies; never
# auto-stop on a time limit (this is a long-running capture).
$settings = New-ScheduledTaskSettingsSet `
    -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries `
    -StartWhenAvailable -RestartInterval (New-TimeSpan -Minutes 1) -RestartCount 999 `
    -ExecutionTimeLimit ([TimeSpan]::Zero) -MultipleInstances IgnoreNew

# Run as SYSTEM so it survives logoff and starts at boot without stored creds.
$principal = New-ScheduledTaskPrincipal -UserId "SYSTEM" -LogonType ServiceAccount -RunLevel Highest

$task = New-ScheduledTask -Action $action -Trigger $triggers -Settings $settings -Principal $principal `
    -Description "recorder_v2: event-driven sub-second PM book + BTC spot capture (T1)."

Register-ScheduledTask -TaskName $TaskName -InputObject $task -Force | Out-Null
Write-Host "Registered scheduled task '$TaskName'."
Write-Host "  Start now:  Start-ScheduledTask -TaskName $TaskName"
Write-Host "  Status:     Get-ScheduledTask -TaskName $TaskName | Get-ScheduledTaskInfo"
Write-Host "  Files land: $OutDir"
