import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.skipif(not shutil.which("node"), reason="Node.js unavailable")
def test_forward_day_switching_and_unsettled_accounts():
    result = subprocess.run(
        [shutil.which("node"), "-"], cwd=ROOT, text=True, encoding="utf8", timeout=15,
        input=r"""
const assert = require("node:assert/strict");
global.window = { refreshAll() {} };
require("./server/static/js/frozen-forward.js");
const button = {}, container = { querySelector() {return button;} };
const escape = v => String(v ?? "").replaceAll("<", "&lt;");
const load = (date, get) => window.FrozenForward.load(container, date, get, escape);
const settled = {
    trade_date:"2027-01-04", latest_date:"2027-01-04", status:"COMPLETE",
    initial_cash:50000, cash:50123, equity:50123, daily_pnl:123, total_pnl:123, return_pct:0.246,
    positions:[], picks:[{source:"平稳回踩", code:"000001", action:"跳过", reason:"<script>"}],
    trades:[{side:"卖出", code:"159915", time:"10:32", pnl:123, fees:5, qty:500, price:2.564}],
    history:[{date:"2027-01-04", equity:50123, buys:0, sells:1}]
};
(async () => {
    await load("", async url => {
        assert.equal(url, "/api/frozen-forward");
        return {status:"NOT_STARTED", first_date:"2027-01-04", initial_cash:50000};
    });
    assert.match(container.innerHTML, /2027-01-04/);
    assert.doesNotMatch(container.innerHTML, /0\.00%|已结算|收盘时空仓/);
    assert.equal(button.onclick, window.refreshAll);
    await load("", async () => ({...settled, status:"BLOCKED", trade_date:"2027-01-05"}));
    assert.match(container.innerHTML, /最近已结算 · 2027-01-04/);
    assert.match(container.innerHTML, /查看调度/);
    assert.doesNotMatch(container.innerHTML, /qr-metrics|10:32|2\.5640/);
    assert.match(container.innerHTML, /每日账本/);
    await load("2027-01-05", async () => settled);
    assert.match(container.innerHTML, /重新加载/);
    let finish;
    const old = load("", () => new Promise(resolve => { finish = resolve; }));
    await load("2027-01-04", async (url, timeout) => {
        assert.equal(url, "/api/frozen-forward?date=2027-01-04");
        assert.ok(timeout > 0);
        return settled;
    });
    finish({status:"RUNNING"});
    await old;
    for (const s of ["+123.00", "10:32", "卖出", "跳过", "累计净收益", "收盘时空仓", "单位净值 1.0025", "仓位 0.0%", "2.5640", "&lt;script>", "trade_date=2027-01-04"]) {
        assert.ok(container.innerHTML.includes(s), s);
    }
    assert.doesNotMatch(container.innerHTML, /<script>|undefined|NaN|正在核算/);
})().catch(err => {console.error(err); process.exitCode = 1;});
""",
        capture_output=True,
    )
    assert result.returncode == 0, result.stderr
