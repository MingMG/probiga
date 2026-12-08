[CmdletBinding()]
param(
    [string]$LauncherPath = "",
    [string]$StateRoot = "",
    [ValidateRange(5, 300)][int]$PollSeconds = 30,
    [switch]$Once,
    [switch]$DryRun,
    [string]$SimulateNow = ""
)

$ErrorActionPreference = "Stop"
Set-StrictMode -Version Latest

$LocalBase = if ($env:LOCALAPPDATA) { $env:LOCALAPPDATA } else { Join-Path $env:USERPROFILE "AppData\Local" }
$ResolvedState = if ($StateRoot) { $StateRoot } else { Join-Path $LocalBase "ProBigA\deduction" }
$ResolvedLauncher = if ($LauncherPath) { $LauncherPath } else { Join-Path $ResolvedState "run-scheduled.ps1" }
$LogRoot = Join-Path $ResolvedState "logs"
$SlotStatePath = Join-Path $ResolvedState "daemon-slots.json"
$LogPath = Join-Path $LogRoot "daemon.log"

function Get-BeijingNow([string]$Override) {
    $tz = [System.TimeZoneInfo]::FindSystemTimeZoneById("China Standard Time")
    if ($Override) {
        return [System.TimeZoneInfo]::ConvertTime([DateTimeOffset]::Parse($Override), $tz).DateTime
    }
    return [System.TimeZoneInfo]::ConvertTime([DateTimeOffset]::UtcNow, $tz).DateTime
}

function Read-SlotState([string]$Path, [string]$TodayStr) {
    $empty = @{ trade_date = $TodayStr; completed = @(); attempts = @{} }
    if (-not (Test-Path -LiteralPath $Path -PathType Leaf)) {
        return $empty
    }
    try {
        $raw = Get-Content -LiteralPath $Path -Raw -Encoding UTF8 | ConvertFrom-Json
        if ([string]$raw.trade_date -ne $TodayStr) {
            return $empty
        }
        $attempts = @{}
        if ($raw.PSObject.Properties["attempts"] -and $raw.attempts) {
            foreach ($prop in $raw.attempts.PSObject.Properties) {
                $attempts[$prop.Name] = @{
                    count = [int]$prop.Value.count
                    last_at = [string]$prop.Value.last_at
                }
            }
        }
        $completedList = @()
        if ($raw.PSObject.Properties["completed"] -and $null -ne $raw.completed) {
            foreach ($item in @($raw.completed)) {
                $s = [string]$item
                if ($s) { $completedList += $s }
            }
        }
        return @{
            trade_date = $TodayStr
            completed = $completedList
            attempts = $attempts
        }
    } catch {
        return $empty
    }
}

function Save-SlotState([string]$Path, [hashtable]$State) {
    $tmp = "$Path.tmp"
    ($State | ConvertTo-Json -Depth 5) | Set-Content -LiteralPath $tmp -Encoding UTF8
    Move-Item -LiteralPath $tmp -Destination $Path -Force
}

function Select-DueSlot([datetime]$BeijingNow, [hashtable]$State, [int]$MaxAttempts = 3, [int]$CooldownSec = 300) {
    if ($BeijingNow.DayOfWeek -in @([DayOfWeek]::Saturday, [DayOfWeek]::Sunday)) {
        return $null
    }
    $hhmm = $BeijingNow.ToString("HH:mm")
    $slot = if ($hhmm -ge "19:50") { "19:50" } elseif ($hhmm -ge "18:45") { "18:45" } else { $null }
    if (-not $slot -or ($State.completed -contains $slot)) {
        return $null
    }
    if ($State.attempts.ContainsKey($slot)) {
        $rec = $State.attempts[$slot]
        if ([int]$rec.count -ge $MaxAttempts) {
            return $null
        }
        if ($rec.last_at) {
            $elapsed = ($BeijingNow - [datetime]::Parse($rec.last_at)).TotalSeconds
            if ($elapsed -ge 0 -and $elapsed -lt $CooldownSec) {
                return $null
            }
        }
    }
    return $slot
}

if ($DryRun) {
    $now = Get-BeijingNow $SimulateNow
    $state = Read-SlotState $SlotStatePath ($now.ToString("yyyy-MM-dd"))
    $due = Select-DueSlot $now $state
    [pscustomobject]@{
        trade_date = $now.ToString("yyyy-MM-dd")
        time_hhmm = $now.ToString("HH:mm")
        due_slot = $due
        completed = @($state.completed)
    } | ConvertTo-Json -Compress
    exit 0
}

if (-not (Test-Path -LiteralPath $ResolvedLauncher -PathType Leaf)) {
    throw "Scheduled launcher missing: $ResolvedLauncher"
}
New-Item -ItemType Directory -Path $ResolvedState, $LogRoot -Force | Out-Null

function Write-DaemonLog([string]$Message) {
    Add-Content -LiteralPath $LogPath -Value ("[{0}] {1}" -f (Get-Date -Format "yyyy-MM-dd HH:mm:ss"), $Message) -Encoding UTF8
}

$CreatedNew = $false
$Mutex = New-Object System.Threading.Mutex($true, "Global\ProBigA.DailyDeductionDaemon", [ref]$CreatedNew)
if (-not $CreatedNew) {
    Write-DaemonLog "EXIT: another ProBigA.DailyDeductionDaemon is already active."
    exit 0
}

$PwshExe = Join-Path $env:SystemRoot "System32\WindowsPowerShell\v1.0\powershell.exe"
try {
    Write-DaemonLog "STARTED pid=$PID launcher=$ResolvedLauncher poll=${PollSeconds}s"
    while ($true) {
        $now = Get-BeijingNow $SimulateNow
        $today = $now.ToString("yyyy-MM-dd")
        $state = Read-SlotState $SlotStatePath $today
        $slot = Select-DueSlot $now $state
        if ($slot) {
            Write-DaemonLog "TRIGGER date=$today slot=$slot time=$($now.ToString('HH:mm:ss'))"
            $exitCode = 1
            try {
                & $PwshExe -WindowStyle Hidden -NoProfile -NonInteractive -ExecutionPolicy Bypass -File $ResolvedLauncher *>> $LogPath
                $exitCode = if ($null -eq $LASTEXITCODE) { 0 } else { [int]$LASTEXITCODE }
            } catch {
                Write-DaemonLog "ERROR date=$today slot=$slot msg=$($_.Exception.Message)"
                $exitCode = 1
            }
            if ($exitCode -eq 0) {
                $done = [System.Collections.Generic.HashSet[string]]::new([string[]]$state.completed)
                [void]$done.Add("18:45")
                if ($slot -eq "19:50") { [void]$done.Add("19:50") }
                $state.completed = @($done)
                $state.attempts.Remove($slot)
                Save-SlotState $SlotStatePath $state
                Write-DaemonLog "SLOT_OK date=$today slot=$slot"
            } else {
                $prev = if ($state.attempts.ContainsKey($slot)) { [int]$state.attempts[$slot].count } else { 0 }
                $state.attempts[$slot] = @{ count = ($prev + 1); last_at = $now.ToString("s") }
                Save-SlotState $SlotStatePath $state
                Write-DaemonLog "SLOT_FAIL date=$today slot=$slot exit=$exitCode attempt=$($prev + 1)"
            }
        }
        if ($Once) { break }
        Start-Sleep -Seconds $PollSeconds
    }
} finally {
    $Mutex.ReleaseMutex()
    $Mutex.Dispose()
}
