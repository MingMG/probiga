[CmdletBinding()]
param(
    [string]$TaskName = "ProBigA Daily Review Deduction Video"
)

$ErrorActionPreference = "Stop"
Set-StrictMode -Version Latest

$LocalBase = if ($env:LOCALAPPDATA) { $env:LOCALAPPDATA } else { Join-Path $env:USERPROFILE "AppData\Local" }
$LauncherPath = Join-Path $LocalBase "ProBigA\deduction\run-scheduled.ps1"
if (-not (Test-Path -LiteralPath $LauncherPath -PathType Leaf)) {
    throw "Scheduled launcher missing: $LauncherPath"
}

$RunAs = [Security.Principal.WindowsIdentity]::GetCurrent().Name
$PwshExe = Join-Path $env:SystemRoot "System32\WindowsPowerShell\v1.0\powershell.exe"
$Action = New-ScheduledTaskAction -Execute $PwshExe -Argument "-WindowStyle Hidden -NoProfile -NonInteractive -ExecutionPolicy Bypass -File `"$LauncherPath`"" -WorkingDirectory (Split-Path -LiteralPath $LauncherPath -Parent)
$Days = @("Monday", "Tuesday", "Wednesday", "Thursday", "Friday")
$TriggerEarly = New-ScheduledTaskTrigger -Weekly -DaysOfWeek $Days -At "18:45"
$TriggerLate = New-ScheduledTaskTrigger -Weekly -DaysOfWeek $Days -At "19:50"
$Principal = New-ScheduledTaskPrincipal -UserId $RunAs -LogonType Interactive -RunLevel Limited
$Settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -StartWhenAvailable -MultipleInstances IgnoreNew -ExecutionTimeLimit (New-TimeSpan -Minutes 20)

Register-ScheduledTask -TaskName $TaskName -TaskPath "\" -Action $Action -Trigger @($TriggerEarly, $TriggerLate) -Principal $Principal -Settings $Settings -Description "Daily 18:45/19:50 automated A+C review deduction MP4 builder and signed upload to ProBigA." -Force | Select-Object TaskName, State
