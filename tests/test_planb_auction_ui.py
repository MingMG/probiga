from pathlib import Path
import shutil
import subprocess

import pytest


@pytest.mark.skipif(not shutil.which("node"), reason="Node.js unavailable")
def test_planb_auction_pair_dates_missing_account_and_reload():
    result = subprocess.run(
        [shutil.which("node"), "-"], cwd=Path(__file__).resolve().parents[1], text=True, encoding="utf8",
        timeout=15, capture_output=True,
        input=r"""
const assert = require("node:assert/strict");
global.window = {refreshAll() {}};
require("./server/static/js/planb-auction.js");
const reload = {}, c = { querySelector() {return reload;} };
const load = (date, get) => window.PlanBAuction.load(c, date, get, v => String(v ?? "").replaceAll("<", "&lt;"));
const empty = {status:"NOT_STARTED", initial_cash:50000, first_date:"2027-01-04"};
const day = "2027-01-04";
const settled = {
    ...empty, status:"COMPLETE", trade_date:day, latest_date:day, breadth:26.62,
    history:[{date:day,breadth:26.62,filtered:50000,unfiltered:50200}],
    filtered:{equity:50000, cash:50000, daily_pnl:0, total_pnl:0, return_pct:0, drawdown_pct:0,
        picks:[{name:"<script>",gap_pct:1.2,action:"放弃",reason:"高开比例不足"}], positions:[], trades:[]},
    unfiltered:{equity:50200,cash:20100,daily_pnl:200,total_pnl:200,return_pct:0.4,drawdown_pct:1.2,
        picks:[{code:"000001",action:"买入"}],positions:[{code:"000001", buy_date:day, qty:100, pnl:200}],
        trades:[{code:"000001",time:"09:31",side:"买入",qty:100,price:22.1,fees:15,pnl:null}]}
};
(async () => {
    await load("", async url => { assert.equal(url,"/api/planb-auction"); return empty; });
    assert.match(c.innerHTML,/50,000/);
    assert.match(c.innerHTML,/2027-01-04/);
    assert.doesNotMatch(c.innerHTML,/已结算|0\.00%|空仓/);
    assert.equal(reload.onclick,window.refreshAll);
    await load("", async () => ({...settled,status:"BLOCKED",trade_date:"2027-01-05",message:"等待凭证"}));
    for (const x of ["等待凭证","最近已结算","查看调度","检查行情"]) assert.ok(c.innerHTML.includes(x));
    assert.doesNotMatch(c.innerHTML,/09:31|累计收益率/);
    for (const payload of [{...settled,filtered:null},{...settled,trade_date:"2027-01-05"}]) {
        await load(day, async () => payload);
        assert.match(c.innerHTML,/重新加载/);
        assert.doesNotMatch(c.innerHTML,/50,200|09:31/);
    }
    let finish;
    const older = load("", () => new Promise(resolve => {finish=resolve;}));
    await load(day, async (url,timeout) => {
        assert.equal(url,"/api/planb-auction?date="+day);
        assert.ok(timeout>0);
        return settled;
    });
    finish(empty);
    await older;
    for (const x of ["26.62%","高开比例不足","09:31","−3.5%","&lt;script>","无成交","空仓",
            "0.40%","1.20%","-200.00","最大回撤","返回最新","trade_date="+day]) assert.ok(c.innerHTML.includes(x),x);
    assert.doesNotMatch(c.innerHTML,/<script>|undefined|NaN/);
})().catch(error => {console.error(error); process.exitCode=1;});
""")
    assert result.returncode == 0, result.stderr
