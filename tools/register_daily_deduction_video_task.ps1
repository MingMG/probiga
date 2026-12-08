[CmdletBinding()]
param(
    [string]$RegisteredRoot = "",
    [switch]$NoStart
)

$ErrorActionPreference = "Stop"
Set-StrictMode -Version Latest

$LocalBase = if ($env:LOCALAPPDATA) { $env:LOCALAPPDATA } else { Join-Path $env:USERPROFILE "AppData\Local" }
$StateRoot = Join-Path $LocalBase "ProBigA\deduction"
$LauncherPath = Join-Path $StateRoot "run-scheduled.ps1"
$RunnerRoot = if ($RegisteredRoot) {
    [System.IO.Path]::GetFullPath($RegisteredRoot)
} else {
    [System.IO.Path]::GetFullPath((Split-Path -Parent $PSScriptRoot))
}
$DaemonScript = Join-Path $RunnerRoot "tools\run_daily_deduction_daemon.ps1"
foreach ($path in @($LauncherPath, $DaemonScript)) {
    if (-not (Test-Path -LiteralPath $path -PathType Leaf)) {
        throw "Required deduction daemon dependency missing: $path"
    }
}

$PwshExe = Join-Path $env:SystemRoot "System32\WindowsPowerShell\v1.0\powershell.exe"
$DaemonArgs = "-WindowStyle Hidden -NoProfile -NonInteractive -ExecutionPolicy Bypass -File `"$DaemonScript`" -LauncherPath `"$LauncherPath`" -StateRoot `"$StateRoot`""

$StartupDir = [Environment]::GetFolderPath("Startup")
New-Item -ItemType Directory -Path $StartupDir -Force | Out-Null
$VbsPath = Join-Path $StartupDir "ProBigA-Daily-Deduction-Video.vbs"
$VbsArgs = $DaemonArgs.Replace('"', '""')
$VbsBody = "Set WshShell = CreateObject(`"WScript.Shell`")`r`nWshShell.Run `"powershell.exe $VbsArgs`", 0, False`r`n"
Set-Content -LiteralPath $VbsPath -Value $VbsBody -Encoding ASCII

$AlreadyRunning = $false
$Existing = $null
if ([System.Threading.Mutex]::TryOpenExisting("Global\ProBigA.DailyDeductionDaemon", [ref]$Existing)) {
    $AlreadyRunning = $true
    $Existing.Dispose()
}

$StartedNow = $false
if (-not $NoStart -and -not $AlreadyRunning) {
    Start-Process -FilePath $PwshExe -ArgumentList $DaemonArgs -WorkingDirectory $StateRoot -WindowStyle Hidden | Out-Null
    Start-Sleep -Seconds 2
    $Check = $null
    if ([System.Threading.Mutex]::TryOpenExisting("Global\ProBigA.DailyDeductionDaemon", [ref]$Check)) {
        $Check.Dispose()
        $StartedNow = $true
    }
}

[pscustomobject]@{
    startup_vbs = $VbsPath
    daemon_script = $DaemonScript
    launcher = $LauncherPath
    state_root = $StateRoot
    already_running = $AlreadyRunning
    started_now = $StartedNow
    active = ($AlreadyRunning -or $StartedNow)
}
