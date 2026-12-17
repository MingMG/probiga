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
assert.deepEqual(a.src, ['pool', 'strat']);
assert.equal(a.sector, '半导体');
assert.equal(a.held, false);
assert.equal(rows[1].held, true);
assert.equal(rows[1].sector, '医药', 'holding industry fills missing sector');

const quotes = {'600001': {change_pct: 2.5}, '600004': {change_pct: -1}};
const base = {src:'all', held:'', cnt:0, sec:'', chg:'', changed:false, sort:'cnt'};
assert.deepEqual(st.filterRows(rows, base, quotes).map(r => r.code), ['600001', '600004']);
assert.deepEqual(st.filterRows(rows, {...base, held:'y'}, quotes).map(r => r.code), ['600004']);
assert.deepEqual(st.filterRows(rows, {...base, cnt:2}, quotes).map(r => r.code), ['600001']);
assert.deepEqual(st.filterRows(rows, {...base, src:'ai'}, quotes).map(r => r.code), ['600004']);
assert.deepEqual(st.filterRows(rows, {...base, chg:'down'}, quotes).map(r => r.code), ['600004']);
assert.deepEqual(st.filterRows(rows, {...base, sec:'半导体'}, quotes).map(r => r.code), ['600001']);
assert.deepEqual(st.filterRows(rows, {...base, chg:'up'}, {}).map(r => r.code), [], 'unknown change never counts as up');
assert.deepEqual(st.filterRows(rows, {...base, changed:true}, quotes, {'600004': {signal:'drop'}}).map(r => r.code), ['600004'], 'only-changed filter keeps stocks with evening events');

const coil = st.extractValidated({
  status: 'ok',
  selected_date: '2026-12-14',
  validated_strategy_pool: [
    {source:'midcap_first_board_relay', status:'PUBLISHED', stock_code:'002555', stock_name:'首板先锋', reason:'中小盘首板', payload:{industry_name:'自动化设备'}},
    {source:'low_chase_coil_flow', status:'PUBLISHED', stock_code:'300124', stock_name:'汇川技术', reason:'温和吸筹'},
    {source:'capacity_hugging_live', status:'BACKTEST_WATCH', stock_code:'000001', stock_name:'平安银行', reason:'回测失败'}
  ]
});
assert.equal(coil.rows.length, 1);
assert.equal(coil.rows[0].code, '300124');
const relay = st.extractOffensive({
  status: 'ok',
  selected_date: '2026-12-14',
  validated_strategy_pool: [
    {source:'midcap_first_board_relay', status:'PUBLISHED', stock_code:'002555', stock_name:'首板先锋', reason:'中小盘首板', payload:{industry_name:'自动化设备'}},
    {source:'low_chase_coil_flow', status:'PUBLISHED', stock_code:'300124', stock_name:'汇川技术', reason:'温和吸筹'},
    {source:'capacity_hugging_live', status:'BACKTEST_WATCH', stock_code:'000001', stock_name:'平安银行', reason:'回测失败'}
  ]
});
assert.equal(relay.rows.length, 1);
assert.equal(relay.rows[0].code, '002555');
assert.equal(relay.rows[0].sector, '自动化设备');

const tac = st.extractTactical({
  data: [{
    review_date: '2026-12-14',
    factor_validation_json: {
      tactical_review: {
        status: 'READY',
        review_date: '2026-12-14',
        market_regime: {regime_label: '震荡轮动'},
        strategy_vetting: {
          approved_executable: [{stock_code:'300124', short_name:'汇川技术', position_plan:'2万'}],
          watch_only_overflow: [{stock_code:'600089', short_name:'特变电工', position_plan:'替补'}],
          vetoed_by_review: [{stock_code:'601991', short_name:'大唐发电', veto_reason:'高潮抢先手'}]
        },
        ecology_scouting: {backtest_failed_watch: [{stock_code:'000001'}]}
      }
    }
  }]
});
assert.equal(tac.byCode['300124'].status, 'approved');
assert.equal(tac.byCode['600089'].status, 'overflow');
assert.equal(tac.byCode['601991'].status, 'vetoed');
const vetRows = [
  {code:'601991', name:'大唐', src:['pool','strat'], reasons:[], sector:'', held:false, vetting:tac.byCode['601991']},
  {code:'600001', name:'普通', src:['pool'], reasons:[], sector:'', held:false},
  {code:'600089', name:'特变', src:['coil'], reasons:[], sector:'', held:false, vetting:tac.byCode['600089']},
  {code:'300124', name:'汇川', src:['coil'], reasons:[], sector:'', held:false, vetting:tac.byCode['300124']}
];
assert.deepEqual(st.filterRows(vetRows, base, {}).map(r => r.code), ['300124', '600089', '600001', '601991']);
"""
    result = subprocess.run([shutil.which("node"), "-"], input=harness, text=True, encoding="utf-8", capture_output=True, timeout=15)
    assert result.returncode == 0, result.stdout + result.stderr


def test_strategy_today_page_is_wired_into_index_and_loader():
    index = (ROOT / "server/static/index.html").read_text(encoding="utf-8")
    app = (ROOT / "server/static/js/app.js").read_text(encoding="utf-8")
    assert 'id="tab-strategy-today"' in index
    assert 'id="shellViewTabs"' in index
    assert '/static/js/strategy-today.js?v=dd2735fbb8299355' in index
    assert index.index("/static/js/strategy-today.js") < index.index("/static/js/app.js")
    loader = app.split("'strategy-today': function (d, c) {", 1)[1].split("'daily-pool': function", 1)[0]
    assert "window.StrategyToday.load" in loader
    assert "poolTruth: candidateCenterStockPoolTruth" in loader
    assert "holdingRisks: filterBattleHoldingRisks" in loader
