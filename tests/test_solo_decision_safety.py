"""Exercise the public loader with synthetic API replies and a controlled browser clock."""

from pathlib import Path
import subprocess


def test_solo_decision_card_tracks_plan_risk_and_expiry():
    code = r"""
const assert = require('node:assert/strict');
let now = Date.UTC(2027, 0, 4, 1, 30), reply, offline = false;
const timers = new Map();
Date.now = () => now;
global.setInterval = (fn, ms) => { timers.set(ms, fn); return ms; };
global.clearInterval = ms => timers.delete(ms);
global.window = {};
global.fetch = async () => {
    if (offline) throw Error('offline');
    return {json: async () => structuredClone(reply)};
};
require('./server/static/js/solo-cockpit.js');
const root = {
    querySelector() { return null; },
    addEventListener(name, fn) { this[name] = fn; },
};
function example() {
    return {
        status: 'ok', verified_strategy_version: 'fixture',
        selection_rule_version: 'V1', selection_rule_current: true,
        trade_date: '2026-12-31', applicable_trade_date: '2027-01-04',
        server_now: '2027-01-04 09:30:00', quote_age_seconds: 0, quote_is_live: true,
        decision: {status: 'TRADE', light: 'YELLOW', headline: '计划待确认'},
        effective_position_cap_pct: 60, effective_single_cap_pct: 60,
        compound_sizing: {current_equity: 50000, available_cash: 50000, s_budget_yuan: 30000,
                          a_budget_yuan: 10000, brake_level: 0, brake_scale: 1, brake_label: '正常'},
        holdings_guard: {items: [], alert_count: 0},
        playbooks: {dragons: [{
            stock_name: '测试候选', stock_code: '000000', auction_status: 'EXECUTABLE',
            quote_is_live: true, live_price: 10, live_snapshot_at: '2027-01-04 09:30:00',
            auction_light: {code: 'GREEN', label: '已确认'},
            verified_plan: {action_tier: 'S', limit_price: 10.39, entry_price: 10, stop_price: 9.50,
                stop_instruction: '止损9.50', weight_pct: 60, buy_date: '2027-01-04'},
        }]},
    };
}
const tick = () => new Promise(resolve => setImmediate(resolve));
async function show(change = () => {}) {
    reply = example();
    change(reply, reply.playbooks.dragons[0]);
    await window.SoloCockpit.load('', root);
    await tick();
    assert.ok(root.innerHTML.includes('scQuickDecisionCard'), root.innerHTML.slice(0, 200));
}
const top = () => root.innerHTML.split('</section>')[0];
function assertBlocked() {
    assert.doesNotMatch(top(), /测试候选|限≤|总仓上限/);
    assert.doesNotMatch(root.innerHTML, /data-sc-qt-side="buy"/);
    assert.match(root.innerHTML, /测试候选/); // still available for review
}
(async () => {
    await show();
    assert.match(top(), /测试候选.*限≤10\.39.*计划止损9\.50/);
    assert.match(root.innerHTML, /data-sc-qt-side="buy".*data-sc-qt-stop="9\.50"/);
    assert.doesNotMatch(root.innerHTML, /9\.87/);
    await show((d,x) => {
        x.live_snapshot_at = '2027-01-04 09:29:01';
        x.capital_flow_breakdown = {available:true, main_net:null, main_label:'主力 0'};
        const next = structuredClone(x);
        next.stock_code = '000001';
        next.stock_name = '新鲜行情';
        next.live_snapshot_at = d.server_now;
        next.verified_plan = {...x.verified_plan, action_tier:'A', weight_pct:20, stop_price:9.60};
        d.playbooks.dragons.push(next);
    });
    assert.match(top(), /测试候选.*新鲜行情.*计划止损9\.60/);
    assert.match(root.innerHTML, /主力净流入未知/);
    now += 2000;
    timers.get(1000)();
    assert.doesNotMatch(top(), /测试候选/);
    assert.match(top(), /新鲜行情/);
    assert.match(root.innerHTML, /个股行情已超时/);
    await show(d => {
        d.holdings_guard.items = [{stock_code:'000002', market_value:28000}];
    });
    assert.match(root.innerHTML, /data-sc-qt-side="buy".*data-sc-qt-shares="100"/);
    for (const change of [
        (d,x) => { x.auction_status = 'INVALIDATED'; },
        (d,x) => { x.auction_status = 'PREMARKET_EXCLUDED'; },
        (d,x) => { x.auction_status = 'WATCH_ONLY'; },
        (d,x) => { x.watch_only = true; },
        (d,x) => { x.live_price = 10.41; },
        (d,x) => { x.live_price = 9.40; },
        (d,x) => { d.landmines_blocked = [{stock_code:x.stock_code}]; },
        d => { d.selection_rule_current = false; },
        d => { delete d.selection_rule_version; },
        (d,x) => { x.auction_status = 'PENDING_AUCTION'; },
        (d,x) => { x.auction_light.code = 'RED'; },
        (d,x) => { x.auction_light.code = 'STANDBY'; },
        (d,x) => { x.verified_plan.stop_price = null; x.stop_price = 9.4; },
        (d,x) => { delete x.verified_plan.limit_price; },
        (d,x) => { x.verified_plan.buy_date = '2026-12-31'; },
        (d,x) => { x.live_snapshot_at = '2027-01-04 09:28:00'; },
        d => { d.decision.status = 'CASH'; },
        d => { d.decision.light = 'RED'; },
        d => { d.compound_sizing.brake_level = 3; },
        d => { d.compound_sizing.brake_scale = 0; },
        d => { d.compound_sizing.available_cash = 100; },
        d => { d.effective_position_cap_pct = 0; },
        d => { d.effective_single_cap_pct = 0; },
        d => { d.quote_age_seconds = null; },
        d => { d.quote_is_live = false; },
        d => { delete d.compound_sizing; },
        d => { delete d.holdings_guard; },
    ]) {
        await show(change);
        assertBlocked();
    }
    assert.match(top(), /持仓数据未知/);
    await show(d => { d.holdings_guard.items = [
        {stock_name:'甲', severity:'warning', label:'临界防守边缘', action:'核对五日线', market_value:1000},
        {stock_name:'乙', severity:'safe', action:'先卖一半提保本', market_value:2000},
    ]; });
    assertBlocked();
    assert.match(top(), /临界防守边缘.*先卖一半提保本/);
    assert.doesNotMatch(top(), /均在防守线内/);
    const audit = {selection_rule_version:'V1', status:'BASELINE', rules:['示例规则'], limitations:['示例限制']};
    await show(d => { delete d.selection_rule_version; d.ablation_audit = audit; });
    assert.match(root.innerHTML, /历史快照，选股规则版本未记录/);
    assert.doesNotMatch(root.innerHTML, /示例规则/);
    await show(d => { d.selection_rule_version = 'V2'; d.ablation_audit = audit; });
    assert.doesNotMatch(root.innerHTML, /示例规则/);
    await show(d => { d.selection_rule_version = 'V1'; d.ablation_audit = audit; });
    assert.match(root.innerHTML, /示例规则.*示例限制/);

    offline = true;
    timers.get(15000)();
    await tick();
    now += 61000;
    timers.get(1000)();
    assertBlocked();
    assert.match(top(), /行情已超时/);
    offline = false;
    timers.get(15000)();
    await tick();
    assert.match(top(), /测试候选/);
    // A click can precede the next timer tick after the browser wakes.
    now += 61000;
    root.click({target:{closest:s => s === '[data-sc-qt-side]' ? {getAttribute:() => 'buy'} : null}});
    assertBlocked();
    window.SoloCockpit.stop();
})().catch(err => { console.error(err); process.exitCode = 1; });
"""
    result = subprocess.run(
        ["node", "-"], input=code, cwd=Path(__file__).resolve().parents[1],
        capture_output=True, encoding="utf-8", timeout=20, check=False,
    )
    assert result.returncode == 0, result.stderr
