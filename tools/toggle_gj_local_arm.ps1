param(
    [switch]$Arm,
    [switch]$Disarm
)

$FlagPath = "D:\国金证券QMT交易端\userdata\probiga_live_broker\ARM_LIVE.flag"
$Dir = Split-Path -Parent $FlagPath
if (!(Test-Path $Dir)) { New-Item -ItemType Directory -Path $Dir -Force | Out-Null }

if ($Arm) {
    Set-Content -Path $FlagPath -Value "ARM_LIVE=1" -Encoding UTF8
    Write-Host "[LIVE ARMED] 本机大QMT实盘锁已开启：$FlagPath" -ForegroundColor Yellow
    Write-Host "注意：仍需在 ProBigA 网页同时打开【国金实盘总开关】并二次确认才会真实报单。" -ForegroundColor Yellow
} elseif ($Disarm) {
    if (Test-Path $FlagPath) { Remove-Item -Force $FlagPath }
    Write-Host "[READONLY SYNC] 本机大QMT实盘锁已关闭（恢复只读同步模式）。" -ForegroundColor Green
} else {
    $isArmed = (Test-Path $FlagPath) -and ((Get-Content $FlagPath -Raw) -match "ARM_LIVE=1")
    Write-Host ("当前本机大QMT实盘锁状态: " + ($(if ($isArmed) { "LIVE_ARMED (已解锁)" } else { "READONLY_SYNC (只读安全锁闭)" })))
}
