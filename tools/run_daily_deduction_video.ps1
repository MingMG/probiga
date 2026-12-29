[CmdletBinding()]
param(
    [string]$RegisteredRoot = "",
    [string]$Date = "",
    [string]$UploadUrl = "",
    [int]$WaitForReviewSec = 180,
    [switch]$Force,
    [switch]$NoUpload
)

$ErrorActionPreference = "Stop"
Set-StrictMode -Version Latest

$ResolvedRoot = if ($RegisteredRoot) {
    [System.IO.Path]::GetFullPath($RegisteredRoot)
} else {
    [System.IO.Path]::GetFullPath((Split-Path -Parent $PSScriptRoot))
}

$LocalAppBase = if ($env:LOCALAPPDATA) { $env:LOCALAPPDATA } else { Join-Path $env:USERPROFILE "AppData\Local" }
$StateRoot = Join-Path $LocalAppBase "ProBigA\deduction"
$ArtifactRoot = Join-Path $StateRoot "artifacts"
$LogRoot = Join-Path $StateRoot "logs"
$FfmpegShared = Join-Path $LocalAppBase "ProBigA\bin\ffmpeg.exe"
foreach ($dir in @($StateRoot, $ArtifactRoot, $LogRoot, (Split-Path -Parent $FfmpegShared))) {
    New-Item -ItemType Directory -Path $dir -Force | Out-Null
}

$LogPath = Join-Path $LogRoot ("deduction-" + (Get-Date -Format "yyyyMMdd") + ".log")
function Write-RunLog([string]$Message) {
    $line = ("[{0}] {1}" -f (Get-Date -Format "yyyy-MM-dd HH:mm:ss"), $Message)
    Add-Content -LiteralPath $LogPath -Value $line -Encoding UTF8
    Write-Output $line
}

$CreatedNew = $false
$Mutex = New-Object System.Threading.Mutex($true, "Global\ProBigA.DailyDeductionVideo", [ref]$CreatedNew)
if (-not $CreatedNew) {
    Write-RunLog "SKIP: another ProBigA.DailyDeductionVideo instance is already running."
    exit 0
}

try {
    # Prefer the venv that carries edge-tts + imageio_ffmpeg while running code from $ResolvedRoot.
    $CandidatePythons = @(
        "e:\My Code\ProBigA\.venv\Scripts\python.exe",
        (Join-Path $ResolvedRoot ".venv\Scripts\python.exe")
    )
    $PythonExe = $CandidatePythons | Where-Object { Test-Path -LiteralPath $_ -PathType Leaf } | Select-Object -First 1
    if (-not $PythonExe) {
        throw "Python executable not found in candidate venvs."
    }

    if (Test-Path -LiteralPath $FfmpegShared -PathType Leaf) {
        $env:PROBIGA_FFMPEG_PATH = $FfmpegShared
    }
    $env:PROBIGA_DEDUCTION_DIR = $ArtifactRoot
    $env:PYTHONDONTWRITEBYTECODE = "1"
    $env:PYTHONUTF8 = "1"
    $env:PYTHONPATH = $ResolvedRoot

    $PyArgs = @("-P", "-m", "biz.review.deduction_studio")
    if ($Date) {
        $PyArgs += $Date
    } else {
        $PyArgs += "--today"
    }
    $PyArgs += @("--wait-for-review-sec", [string]$WaitForReviewSec, "--skip-if-unchanged", "--json")
    if ($Force) {
        $PyArgs += "--force"
    }
    if (-not $NoUpload) {
        $EffectiveUploadUrl = if ($UploadUrl) {
            $UploadUrl
        } elseif ($env:PROBIGA_DEDUCTION_UPLOAD_URL) {
            $env:PROBIGA_DEDUCTION_UPLOAD_URL
        } else {
            "http://127.0.0.1:18000"
        }
        $PyArgs += @("--upload", "--upload-url", $EffectiveUploadUrl)
    }

    Write-RunLog "START root=$ResolvedRoot python=$PythonExe args=$($PyArgs -join ' ')"
    # Keep full Python stderr tracebacks in the log instead of aborting on line 1.
    $Output = @()
    $ExitCode = 1
    $PrevEap = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        $Output = & $PythonExe @PyArgs 2>&1
        $ExitCode = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = $PrevEap
    }
    foreach ($Line in @($Output)) {
        if ($null -ne $Line) {
            Write-RunLog ([string]$Line)
        }
    }
    if ($ExitCode -ne 0) {
        throw "deduction_studio exited with code $ExitCode"
    }
    Write-RunLog "COMPLETE status=ok"
} finally {
    $Mutex.ReleaseMutex()
    $Mutex.Dispose()
}
