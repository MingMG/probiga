param(
    [Parameter(Mandatory=$true)][string]$AccountId,
    [switch]$ArmLive,
    [int]$Interval = 10
)

$ErrorActionPreference = "Stop"
$Py = "E:\My Code\ProBigA\runtime\qmt-py313\Scripts\python.exe"
$Script = Join-Path $PSScriptRoot "gj_qmt_live_bridge.py"

$env:GJ_QMT_ACCOUNT_ID = $AccountId
if ($ArmLive) {
    $env:GJ_LIVE_TRADING_ARMED = "1"
    Write-Host "[LIVE ARMED] 本机实盘锁已开启：需网页端国金实盘总开关同时打开才会真实报单！" -ForegroundColor Yellow
} else {
    $env:GJ_LIVE_TRADING_ARMED = "0"
    Write-Host "[READONLY SYNC] 当前为只读同步模式：实时同步国金资金与持仓，绝不发送任何真实委托。" -ForegroundColor Green
}

& $Py $Script --account $AccountId --interval $Interval
