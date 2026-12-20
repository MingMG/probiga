<#
.SYNOPSIS
Release-tracked launcher for ProBigA MySQL Disk Monitor on Windows.
Keeps the local monitor checkout synced to the merged origin/main release branch
(never pinned to an old detached commit) and runs check_mysql_disk_space.py every 30 minutes.
#>
param(
    [string]$MonitorDir = (Join-Path $env:LOCALAPPDATA "ProBigA\disk-monitor"),
    [string]$RepoRoot = "E:\My Code\ProBigA",
    [int]$IntervalMinutes = 30
)

$ErrorActionPreference = "Continue"
$PythonExe = Join-Path $RepoRoot ".venv\Scripts\pythonw.exe"
if (!(Test-Path -LiteralPath $PythonExe -PathType Leaf)) {
    $PythonExe = Join-Path $RepoRoot ".venv\Scripts\python.exe"
}

function Sync-MonitorToMain {
    try {
        if (!(Test-Path -LiteralPath $MonitorDir -PathType Container)) {
            & git -C $RepoRoot -c http.https://github.com/.proxy= fetch origin main 2>&1 | Out-Null
            & git -C $RepoRoot worktree add --detach $MonitorDir origin/main 2>&1 | Out-Null
            return
        }
        & git -C $MonitorDir -c http.https://github.com/.proxy= fetch origin main 2>&1 | Out-Null
        if ($LASTEXITCODE -eq 0) {
            $target = (& git -C $MonitorDir rev-parse origin/main 2>&1 | Select-Object -First 1).ToString().Trim()
            $current = (& git -C $MonitorDir rev-parse HEAD 2>&1 | Select-Object -First 1).ToString().Trim()
            if ($target -and $target -ne $current) {
                & git -C $MonitorDir checkout --detach --force origin/main 2>&1 | Out-Null
            }
        }
    } catch {
        # Continue with existing checkout if GitHub is temporarily unreachable at boot.
    }
}

Sync-MonitorToMain
$ScriptPath = Join-Path $MonitorDir "tools\check_mysql_disk_space.py"
$EnvSrc = Join-Path $RepoRoot ".env"
$EnvDst = Join-Path $MonitorDir ".env"
if ((Test-Path -LiteralPath $EnvSrc -PathType Leaf) -and !(Test-Path -LiteralPath $EnvDst -PathType Leaf)) {
    Copy-Item -LiteralPath $EnvSrc -Destination $EnvDst -Force
}

Start-Process -FilePath $PythonExe -ArgumentList "-B `"$ScriptPath`" --daemon --interval-minutes $IntervalMinutes" -WorkingDirectory $MonitorDir -WindowStyle Hidden
