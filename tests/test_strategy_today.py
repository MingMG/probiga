import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
MODULE = ROOT / "server/static/js/strategy-today.js"


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js unavailable")
def test_strategy_today_merges_sources_marks_holdings_and_filters():
    harness = "const assert=require('node:assert/strict');const st=require(" + repr(str(MODULE)) + ");\n" + r"""
const pool = st.extractPool({status:'ok', selected_date:'2026-12-11', data:[
  {source:'daily_pool', stock_code:'600001', stock_name:'甲', reason:'放量', decision_card:{logic:{summary:'板块走强'}}},
  {source:'other', stock_code:'600009', stock_name:'不该出现'}
]});
assert.equal(pool.rows.length, 1);
assert.equal(pool.rows[0].reason, '板块走强');

const pending = st.extractStrategy({data:{items:[{stock_code:'600002', is_strategy_candidate:true}]}}, '2026-12-11',
  () => ({ready:false, reason:'正式票池尚未发布'}));
assert.deepEqual(pending.rows, [], 'unverified strategy run is not listed as today picks');
assert.equal(pending.error, '正式票池尚未发布');

const strat = st.extractStrategy({data:{trade_date:'2026-12-11', items:[
  {stock_code:'600001.SH', stock_name:'甲', is_strategy_candidate:true, features:{theme_name:'半导体'}, action_plan:{label:'等待回踩'}},
  {stock_code:'600003', is_strategy_candidate:false}
]}}, '2026-12-11', () => ({ready:true}));
assert.equal(strat.rows.length, 1);

const ai = st.extractAi({date:'2026-12-11', data:[{stock_code:'600004', short_name:'丁', recommend_reason:'业绩超预期'}]});
const jq = st.extractJq([{strategy_name:'低估值', date:'2026-12-11', picks:[{stock_code:'600001', short_name:'甲', reason:'PE低'}]}, {error:'超时'}]);
assert.equal(jq.rows.length, 1);
assert.equal(st.extractAi({error:'boom'}).error, 'boom');

const rows = st.mergeRows({pool, strat, ai, jq}, [{stock_code:'600004', shares:100, industry_name:'医药'}]);
assert.deepEqual(rows.map(r => r.code), ['600001', '600004'], 'one row per stock, codes normalized');
const a = rows[0];
assert.deepEqual(a.src, ['pool', 'strat', 'jq']);
assert.equal(a.sector, '半导体');
assert.equal(a.held, false);
assert.equal(rows[1].held, true);
assert.equal(rows[1].sector, '医药', 'holding industry fills missing sector');

const quotes = {'600001': {change_pct: 2.5}, '600004': {change_pct: -1}};
const base = {src:'all', held:'', cnt:0, sec:'', chg:'', sort:'cnt'};
assert.deepEqual(st.filterRows(rows, base, quotes).map(r => r.code), ['600001', '600004']);
assert.deepEqual(st.filterRows(rows, {...base, held:'y'}, quotes).map(r => r.code), ['600004']);
assert.deepEqual(st.filterRows(rows, {...base, cnt:2}, quotes).map(r => r.code), ['600001']);
assert.deepEqual(st.filterRows(rows, {...base, src:'ai'}, quotes).map(r => r.code), ['600004']);
assert.deepEqual(st.filterRows(rows, {...base, chg:'down'}, quotes).map(r => r.code), ['600004']);
assert.deepEqual(st.filterRows(rows, {...base, sec:'半导体'}, quotes).map(r => r.code), ['600001']);
assert.deepEqual(st.filterRows(rows, {...base, chg:'up'}, {}).map(r => r.code), [], 'unknown change never counts as up');
"""
    result = subprocess.run([shutil.which("node"), "-"], input=harness, text=True, encoding="utf-8", capture_output=True, timeout=15)
    assert result.returncode == 0, result.stdout + result.stderr


def test_strategy_today_page_is_wired_into_index_and_loader():
    index = (ROOT / "server/static/index.html").read_text(encoding="utf-8")
    app = (ROOT / "server/static/js/app.js").read_text(encoding="utf-8")
    assert 'id="tab-strategy-today"' in index
    assert 'id="shellViewTabs"' in index
    assert index.index("/static/js/strategy-today.js") < index.index("/static/js/app.js")
    loader = app.split("'strategy-today': function (d, c) {", 1)[1].split("'daily-pool': function", 1)[0]
    assert "window.StrategyToday.load" in loader
    assert "poolTruth: candidateCenterStockPoolTruth" in loader
    assert "holdingRisks: filterBattleHoldingRisks" in loader
