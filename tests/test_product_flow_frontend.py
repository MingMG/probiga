import json
from pathlib import Path
import shutil
import subprocess

import pytest


ROOT = Path(__file__).resolve().parents[1]


def _script() -> str:
    return (ROOT / "server/static/js/app.js").read_text(encoding="utf-8")


def test_watchlist_keeps_existing_table_and_adds_live_sequence_numbers():
    script = _script()
    portfolio = script.split("portfolio: function", 1)[1].split(
        "datasource: function", 1
    )[0]

    assert '<th class="pf-row-number-col">编号</th>' in portfolio
    assert "'<td class=\\\"pf-row-number\\\">'+(idx + 1)+'</td>'" in portfolio
    assert "function pfRenumberRows(table)" in portfolio
    assert "pfRenumberRows(tb);" in portfolio
    assert "tbody tr[draggable] .pf-row-number" in portfolio
    for existing_column in (
        "代码",
        "名称",
        "现价",
        "涨跌%",
        "成本",
        "持有",
        "当日盈亏",
        "持仓盈亏",
        "收益率",
        "资金态度/净流",
        "盯盘建议",
        "数据时刻",
        "来源",
        "操作",
        "分析",
        "历史",
    ):
        assert existing_column in portfolio


def test_combined_hot_rank_keeps_original_order_and_adds_non_ranking_context():
    script = _script()
    renderer = script.split("function renderFusedData(container, res, requestedDate)", 1)[1].split(
        "/* ===== 合并Tab辅助函数 ===== */", 1
    )[0]

    original_columns = (
        "['排名', '代码', '名称', '行业', '人气标签', '概念板块', '涨跌幅', "
        "'东财排', '同花顺', '雪球', '新浪', '综合分', '来源', '分时', '我的关联']"
    )
    assert original_columns in renderer
    assert ".sort(" not in renderer
    assert "r.fused_rank" in renderer
    assert "r.total_score" in renderer
    assert "沿用系统现有综合分与排名" in renderer
    assert "自选和策略关联不参与排序" in renderer
    assert "查看市场趋势与风格" in renderer
    assert "switchTab(\\'sentiment\\')" in renderer
    assert "fetchRawJsonWithTimeout('/api/portfolio/codes', 12000)" in renderer
    assert "fetchRawJsonWithTimeout(path, 12000)" in renderer
    assert "'/api/v3/stock-pool'" in renderer
    assert "item.is_strategy_candidate !== true" in renderer
    assert "candidateCenterStockPoolIsReadable(pool)" in renderer
    assert "策略关系待核验" in renderer
    assert "card('4源'" not in renderer

    # Stock details provide the one mutation entry; rank rendering only reads.
    assert "nameLink(code, '查看依据')" in renderer
    assert "'/api/portfolio/add'" not in renderer
    assert "'/api/portfolio/remove/'" not in renderer
    assert "hotRankAddWatch" not in renderer


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js unavailable")
def test_hot_rank_strategy_relations_ignore_old_date_responses():
    script = _script()
    start = script.index("    function refreshHotRankStrategyRelations(force)")
    end = script.index("    function refreshHotRankContext()", start)
    helper = script[start:end]
    harness = f"""
const assert = require('assert');
global.window = {{}};
let target = '2026-09-04';
let calls = [];
function recommendationDateValue() {{ return target; }}
function currentDateValue() {{ return target; }}
function updateHotRankRelationCells() {{}}
function candidateCenterStockPoolIsReadable() {{ return true; }}
function deferred() {{
  let resolve, reject;
  const promise = new Promise((yes, no) => {{ resolve = yes; reject = no; }});
  return {{promise, resolve, reject}};
}}
function fetchRawJsonWithTimeout(path) {{
  const request = deferred();
  calls.push({{path, request}});
  return request.promise;
}}
{helper}
function pool(day, code) {{
  return {{data:{{
    decision_session_date:day, trade_date:day,
    items:[{{stock_code:code,is_strategy_candidate:true,strategy_keys:['策略'+code]}}]
  }}}};
}}
(async function() {{
  const oldRequest = refreshHotRankStrategyRelations(false);
  target = '2026-09-05';
  const newRequest = refreshHotRankStrategyRelations(false);
  assert.strictEqual(calls.length, 2, 'a new date must start its own request');
  calls[1].request.resolve(pool('2026-09-05', '000002'));
  await newRequest;
  calls[0].request.resolve(pool('2026-09-04', '000001'));
  await oldRequest;
  assert.strictEqual(window._hotStrategyDate, '2026-09-05');
  assert.deepStrictEqual(Object.keys(window._hotStrategyCodes), ['000002']);
  assert.strictEqual(window._hotStrategyCodesReady, true);

  const sameTarget = refreshHotRankStrategyRelations(true);
  const reused = refreshHotRankStrategyRelations(false);
  assert.strictEqual(sameTarget, reused, 'the same date should reuse its in-flight request');
  calls[2].request.resolve(pool('2026-09-05', '000003'));
  await sameTarget;

  target = '2026-09-06';
  const mismatched = refreshHotRankStrategyRelations(true);
  calls[3].request.resolve(pool('2026-09-05', '000004'));
  await mismatched;
  assert.strictEqual(window._hotStrategyCodesReady, false);
  assert.deepStrictEqual(window._hotStrategyCodes, {{}});
  assert.match(window._hotStrategyCodesError, /日期与当前热榜日期不一致/);
  const staleEvidence = refreshHotRankStrategyRelations(true);
  const stalePool = pool(target, '000005');
  stalePool.data.trade_date = '2026-09-05';
  calls[4].request.resolve(stalePool);
  await staleEvidence;
  assert.strictEqual(window._hotStrategyCodesReady, false);
  assert.deepStrictEqual(window._hotStrategyCodes, {{}});
  assert.match(window._hotStrategyCodesError, /日期与完整性校验/);
  process.stdout.write(JSON.stringify({{status:'PASS'}}));
}})().catch(function(error) {{ console.error(error); process.exit(1); }});
"""
    result = subprocess.run(
        [shutil.which("node") or "node", "-"],
        input=harness,
        text=True,
        capture_output=True,
        check=False,
        encoding="utf-8",
    )
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == {"status": "PASS"}


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js unavailable")
def test_hot_rank_subview_ignores_stale_view_and_date_responses():
    script = _script()
    start = script.index("    function hotRankRequestContext(viewId, dateValue)")
    end = script.index("    function marketTrendPayload(payload)", start)
    helpers = script[start:end]
    loader = script.split("        fused: function (d, c) {", 1)[1].split(
        "        /* ── 板块分析", 1
    )[0]

    assert "hotRankRequestContext(vid, requestDate)" in loader
    for call in (
        "loadFusedTab(requestDate, body, liveRefresh, requestContext)",
        "loadEastTab(requestDate, body, requestContext)",
        "loadThsTab(requestDate, body, requestContext)",
        "loadXqTab(requestDate, body, requestContext)",
        "loadSinaTab(requestDate, body, requestContext)",
    ):
        assert call in loader

    harness = """
const assert = require('assert');
global.window = {_subViewState:{fused:'fused'}};
let activeTab = 'fused';
let activeDate = '2026-09-04';
let MARKET_CLOCK = {is_intraday:false, ui_trade_date:'2026-09-05'};
const requests = [];
const container = {innerHTML:'initial'};
function activeTabId() { return activeTab; }
function currentDateValue() { return activeDate; }
function isTradingTime() { return MARKET_CLOCK.is_intraday === true; }
function deferred() {
  let resolve, reject;
  const promise = new Promise((yes, no) => { resolve = yes; reject = no; });
  return {promise, resolve, reject};
}
function apiGet(path) {
  const request = deferred();
  requests.push({path, request});
  return request.promise;
}
function syncDateFromResponse() {}
function renderFusedData(target) { target.innerHTML = 'fused'; }
function card() { return ''; }
function rankBadge() { return ''; }
function nameLink() { return ''; }
function clsPct() { return ''; }
function pct() { return ''; }
function fmt() { return ''; }
function minuteBtn() { return ''; }
function sourceTag() { return ''; }
function fmtMoney() { return ''; }
function escHtml(value) { return String(value || ''); }
""" + helpers + """
(async function() {
  const oldFusedContext = hotRankRequestContext('fused', activeDate);
  const oldFused = loadFusedTab(activeDate, container, false, oldFusedContext);

  window._subViewState.fused = 'east';
  const eastContext = hotRankRequestContext('east', activeDate);
  const east = loadEastTab(activeDate, container, eastContext);
  requests[1].request.resolve({data:[]});
  await east;
  assert.match(container.innerHTML, /暂无数据/);

  requests[0].request.resolve({data:[{stock_code:'000001'}]});
  await oldFused;
  assert.match(container.innerHTML, /暂无数据/, 'old fused response must not overwrite the selected East view');

  window._subViewState.fused = 'fused';
  const oldDateContext = hotRankRequestContext('fused', activeDate);
  const oldDate = loadFusedTab(activeDate, container, false, oldDateContext);
  activeDate = '2026-09-05';
  requests[2].request.resolve({data:[{stock_code:'000002'}]});
  await oldDate;
  assert.match(container.innerHTML, /暂无数据/, 'response for the previous date must not write the DOM');
  process.stdout.write(JSON.stringify({status:'PASS'}));
})().catch(function(error) { console.error(error); process.exit(1); });
"""
    result = subprocess.run(
        [shutil.which("node") or "node", "-"],
        input=harness,
        text=True,
        capture_output=True,
        check=False,
        encoding="utf-8",
    )
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == {"status": "PASS"}


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js unavailable")
def test_hot_rank_fused_uses_live_only_for_the_clock_live_date_and_rejects_mismatches():
    script = _script()
    start = script.index("    function hotRankRequestContext(viewId, dateValue)")
    end = script.index("    function marketTrendPayload(payload)", start)
    helpers = script[start:end]
    harness = """
const assert = require('assert');
global.window = {_subViewState:{fused:'fused'}};
let activeDate = '2026-09-04';
let MARKET_CLOCK = {is_intraday:true, ui_trade_date:'2026-09-06', recommendation_trade_date:'2026-09-06'};
const requests = [];
const renderedDates = [];
const container = {innerHTML:'initial'};
function activeTabId() { return 'fused'; }
function currentDateValue() { return activeDate; }
function isTradingTime() { return MARKET_CLOCK.is_intraday === true; }
function deferred() {
  let resolve, reject;
  const promise = new Promise((yes, no) => { resolve = yes; reject = no; });
  return {promise, resolve, reject};
}
function apiGet(path) {
  const request = deferred();
  requests.push({path, request});
  return request.promise;
}
function syncDateFromResponse() {}
function renderFusedData(target, response) { renderedDates.push(response.date); target.innerHTML = response.date; }
function card() { return ''; }
function rankBadge() { return ''; }
function nameLink() { return ''; }
function clsPct() { return ''; }
function pct() { return ''; }
function fmt() { return ''; }
function minuteBtn() { return ''; }
function sourceTag() { return ''; }
function fmtMoney() { return ''; }
function escHtml(value) { return String(value || ''); }
""" + helpers + """
(async function() {
  let context = hotRankRequestContext('fused', activeDate);
  const historical = loadFusedTab(activeDate, container, false, context);
  assert.strictEqual(requests[0].path, '/fused?snapshot_date=2026-09-04&top=100');
  requests[0].request.resolve({date:'2026-09-04', data:[{stock_code:'000001'}]});
  await historical;
  assert.deepStrictEqual(renderedDates, ['2026-09-04']);

  activeDate = '2026-09-06';
  context = hotRankRequestContext('fused', activeDate);
  const mismatchedLive = loadFusedTab(activeDate, container, false, context);
  assert.strictEqual(requests[1].path, '/fused-live?top=100');
  requests[1].request.resolve({date:'2026-09-05', live:true, data:[{stock_code:'000002'}]});
  await new Promise(resolve => setImmediate(resolve));
  assert.strictEqual(requests[2].path, '/fused?snapshot_date=2026-09-06&top=100');
  assert.deepStrictEqual(renderedDates, ['2026-09-04'], 'wrong-date live data must never render');
  requests[2].request.resolve({date:'2026-09-06', data:[{stock_code:'000003'}]});
  await mismatchedLive;
  assert.deepStrictEqual(renderedDates, ['2026-09-04', '2026-09-06']);

  MARKET_CLOCK.is_intraday = false;
  context = hotRankRequestContext('fused', activeDate);
  const closed = loadFusedTab(activeDate, container, false, context);
  assert.strictEqual(requests[3].path, '/fused?snapshot_date=2026-09-06&top=100');
  requests[3].request.resolve({date:'2026-09-06', data:[{stock_code:'000004'}]});
  await closed;
  process.stdout.write(JSON.stringify({status:'PASS'}));
})().catch(function(error) { console.error(error); process.exit(1); });
"""
    result = subprocess.run(
        [shutil.which("node") or "node", "-"],
        input=harness,
        text=True,
        capture_output=True,
        check=False,
        encoding="utf-8",
    )
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == {"status": "PASS"}


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js unavailable")
def test_hot_rank_manual_request_is_not_preempted_by_interval_refresh():
    script = _script()
    start = script.index("    function hotRankRequestContext(viewId, dateValue)")
    end = script.index("    function marketTrendPayload(payload)", start)
    failure_start = script.index("    function hotRankEmptyState(")
    helpers = script[failure_start:script.index("    function renderHotRankTable", failure_start)] + script[start:end]
    loader = script.split("        fused: function (d, c) {", 1)[1].split(
        "        /* ── 板块分析", 1
    )[0]

    assert "return runHotRankRequest(requestContext" in loader
    assert "!hotRankCanUseLiveDate(currentDateValue()) || hotRankRequestPending()" in loader
    assert ".finally(function () { window._hotRankLiveInFlight = false; })" not in loader

    harness = """
const assert = require('assert');
global.window = {_subViewState:{fused:'east'}};
let activeDate = '2026-09-04';
const requests = [];
const container = {innerHTML:'fused-old', insertAdjacentHTML(where, html) { this.innerHTML = html + this.innerHTML; }};
function activeTabId() { return 'fused'; }
function currentDateValue() { return activeDate; }
function deferred() {
  let resolve, reject;
  const promise = new Promise((yes, no) => { resolve = yes; reject = no; });
  return {promise, resolve, reject};
}
function apiGet(path) {
  const request = deferred();
  requests.push({path, request});
  return request.promise;
}
function syncDateFromResponse() {}
function renderFusedData(target) { target.innerHTML = 'fused'; }
function card() { return ''; }
function rankBadge() { return ''; }
function nameLink() { return ''; }
function clsPct() { return ''; }
function pct() { return ''; }
function fmt() { return ''; }
function minuteBtn() { return ''; }
function sourceTag() { return ''; }
function fmtMoney() { return ''; }
function escHtml(value) { return String(value || ''); }
function renderHotRankTable(target, id) { target.innerHTML = id; }
""" + helpers + """
(async function() {
  let refreshFactories = 0;
  function intervalTick() {
    if (hotRankRequestPending()) return Promise.resolve('skipped');
    const context = hotRankRequestContext('east', activeDate);
    return runHotRankRequest(context, function() {
      refreshFactories += 1;
      return loadEastTab(activeDate, container, context);
    }).catch(function() { return 'failed'; });
  }

  const manualContext = hotRankRequestContext('east', activeDate);
  const manual = runHotRankRequest(manualContext, function() {
    return loadEastTab(activeDate, container, manualContext);
  });
  assert.strictEqual(hotRankRequestPending(), true);
  assert.strictEqual(await intervalTick(), 'skipped');
  assert.strictEqual(refreshFactories, 0);
  assert.strictEqual(requests.length, 1);

  requests[0].request.resolve({date:activeDate,data:[{stock_code:'000001', change_pct:1}]});
  await manual;
  assert.strictEqual(container.innerHTML, 'east');
  assert.strictEqual(hotRankRequestPending(), false);

  const failedRefresh = intervalTick();
  assert.strictEqual(refreshFactories, 1);
  requests[1].request.reject(new Error('refresh failed'));
  const failed = await failedRefresh;
  assert.strictEqual(failed.retained, true);
  assert.strictEqual(failed.loadError, 'refresh failed');
  assert.match(container.innerHTML, /上次成功数据.*refresh failed.*east/);
  assert.strictEqual(hotRankRequestPending(), false);

  const olderGate = deferred();
  const olderContext = hotRankRequestContext('east', activeDate);
  const older = runHotRankRequest(olderContext, function() { return olderGate.promise; });
  const newerGate = deferred();
  const newerContext = hotRankRequestContext('east', activeDate);
  const newer = runHotRankRequest(newerContext, function() { return newerGate.promise; });
  olderGate.resolve();
  await older;
  assert.strictEqual(hotRankRequestPending(), true, 'older finally must not clear the newer token');
  newerGate.resolve();
  await newer;
  assert.strictEqual(hotRankRequestPending(), false);
  process.stdout.write(JSON.stringify({status:'PASS'}));
})().catch(function(error) { console.error(error); process.exit(1); });
"""
    result = subprocess.run(
        [shutil.which("node") or "node", "-"],
        input=harness,
        text=True,
        capture_output=True,
        check=False,
        encoding="utf-8",
    )
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == {"status": "PASS"}


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js unavailable")
def test_hot_rank_membership_ignores_old_reads_and_exposes_failure_as_unknown():
    script = _script()
    start = script.index("    function refreshHotRankMembership(force)")
    helper = script[start:script.index("    function refreshHotRankStrategyRelations(force)", start)]
    harness = "const assert=require('assert');\n" + helper + r"""
global.window={};
const requests=[];
function updateHotRankRelationCells() {}
function fetchRawJsonWithTimeout(path) {
  assert.strictEqual(path,'/api/portfolio/codes');
  let resolve,reject; const promise=new Promise((yes,no)=>{resolve=yes;reject=no;});
  requests.push({resolve,reject}); return promise;
}
(async function(){
  const oldRead=refreshHotRankMembership(false);
  assert.strictEqual(refreshHotRankMembership(false),oldRead);
  const newRead=refreshHotRankMembership(true);
  requests[1].resolve({data:[{stock_code:'000001'},{stock_code:'000000'},{stock_code:'evil'}]});
  await newRead;
  requests[0].resolve({data:[]}); await oldRead;
  assert.deepStrictEqual(window._hotWatchCodes,{'000001':true});
  assert.strictEqual(window._hotWatchCodesReady,true);
  const failed=refreshHotRankMembership(true);
  assert.strictEqual(window._hotWatchCodesReady,false);
  requests[2].reject(new Error('source unavailable')); await failed;
  assert.deepStrictEqual(window._hotWatchCodes,{});
  assert.strictEqual(window._hotWatchCodesReady,false);
  assert.strictEqual(window._hotWatchCodesError,'source unavailable');
})().catch(error=>{console.error(error);process.exit(1)});
"""
    result = subprocess.run([shutil.which("node"), "-"], input=harness, text=True, encoding="utf-8", capture_output=True)
    assert result.returncode == 0, result.stderr


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js unavailable")
def test_hot_rank_relation_links_use_stock_details_and_never_write_on_render():
    script = _script()
    start = script.index("    function hotRankRelationHtml(code)")
    helper = script[start:script.index("    function updateHotRankRelationCells()", start)]
    link = script[script.index("    function nameLink(code, name)"):script.index("    function conceptNameLink(")]
    harness = "const assert=require('assert');\n" + helper + link + r"""
global.window={_hotWatchCodesReady:true,_hotWatchCodes:{'000001':true},
  _hotStrategyCodesReady:true,_hotStrategyDate:'2026-09-04',_hotStrategyCodes:{'000001':['test <script>']}};
let day='2026-09-04';
function currentDateValue(){return day;}
function escHtml(s){return String(s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/"/g,'&quot;');}
function fetch(){throw Error('relation rendering may not write or fetch');}
let html=hotRankRelationHtml('000001');
assert.match(html,/当前自选/);
assert.match(html,/当日策略候选/);
assert.match(html,/href="\/\?tab=workbench&stock_code=000001"/);
assert.match(html,/openStockDetail\('000001'\)/);
assert.match(html,/查看依据/);
assert.doesNotMatch(html,/<script>/);
assert.match(html,/test &lt;script>/);
day='2026-09-05';
assert.match(hotRankRelationHtml('000001'),/策略关系待核验/);
window._hotWatchCodesReady=false; window._hotWatchCodesError='network failed';
assert.match(hotRankRelationHtml('000001'),/自选关系待核验/);
assert.match(hotRankRelationHtml('000001'),/network failed/);
assert.doesNotMatch(hotRankRelationHtml('000000'),/href=/);
assert.doesNotMatch(hotRankRelationHtml('bad'),/href=/);
"""
    result = subprocess.run([shutil.which("node"), "-"], input=harness, text=True, encoding="utf-8", capture_output=True)
    assert result.returncode == 0, result.stderr


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js unavailable")
def test_hot_rank_preserves_rank_order_and_membership_refreshes_after_explicit_mutation():
    script = _script()
    start = script.index("    function renderFusedData(")
    render = script[start:script.index("    function hotRankRelationHtml(", start)]
    start = script.index("    function pfReloadAfterMutation()")
    mutation = script[start:script.index("    window.pfAdd =", start)]
    harness = "const assert=require('assert');\n" + render + mutation + r"""
let relationReads=0, tab='fused';
function card(){return '';}
function fusedSourceSummary(){return '';}
function rankBadge(v){return v;}
function nameLink(code){return code;}
function clsPct(){return '';}
function pct(v){return String(v);}
function fmt(v){return String(v);}
function sourceTag(v){return v;}
function minuteBtn(){return '';}
function hotRankRelationHtml(){return 'current context';}
function escHtml(v){return String(v).replace(/</g,'&lt;');}
function refreshHotRankContext(){relationReads++;return Promise.resolve();}
const rendered=[];
function renderHotRankTable(target,id,cols,rows,rowHtml) {
  rows.forEach(row=>rendered.push({code:row.stock_code,html:rowHtml(row)}));
  assert.strictEqual(cols[cols.length-1],'我的关联');
}
const rows=[{stock_code:'000002',fused_rank:1,total_score:99,east_rank:1,ths_rank:2,pop_tag:'<img>',concept_tag:'<script>'},
  {stock_code:'000001',fused_rank:2,total_score:98}];
renderFusedData({}, {data:rows}, '2026-09-04');
assert.deepStrictEqual(rendered.map(row=>row.code),['000002','000001']);
assert.strictEqual(relationReads,1);
assert.doesNotMatch(rendered[0].html,/<img>|<script>/);
const calls=[];
function activeTabId(){return tab;}
function refreshHotRankMembership(force){calls.push(['membership',force]);return Promise.resolve();}
function refreshLoadTab(page,options){calls.push([page,options.force]);return Promise.resolve();}
pfReloadAfterMutation();
assert.deepStrictEqual(calls,[['membership',true],['portfolio',false]]);
calls.length=0;tab='portfolio';pfReloadAfterMutation();
assert.deepStrictEqual(calls,[['portfolio',false]]);
"""
    result = subprocess.run([shutil.which("node"), "-"], input=harness, text=True, encoding="utf-8", capture_output=True)
    assert result.returncode == 0, result.stderr


def test_navigation_preserves_original_research_and_portfolio_labels():
    script = _script()
    layout = script.split("var APP_NAV = [", 1)[1].split("var sidebarRouteByTab", 1)[0]
    for text in ("今天看什么", "自己选股", "策略灵不灵", "策略选股结果", "我的持仓", "交易与复盘"):
        assert text in layout
    for tab in ("strategy-today", "trading-v3-candidates", "screen", "strategy-center", "portfolio"):
        assert "'" + tab + "'" in layout
    assert "label:'市场情绪与风格'" in layout


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js unavailable")
def test_navigation_maps_all_prior_ids_and_registers_its_existing_loaders():
    script = _script()
    layout = "var LOADERS = {" + script.split("var LOADERS = {", 1)[1].split("var SIDEBAR_GROUP_STATE_KEY", 1)[0]
    harness = "const assert=require('node:assert/strict'); const PAGE_TITLES={};\n" + layout + r"""
const items=APP_NAV.flatMap(group=>group.items);
const ids=items.map(item=>item.id);
assert.strictEqual(new Set(ids).size,ids.length);
assert.deepStrictEqual(APP_NAV.map(group=>group.group),[
 '今日工作台','大盘与外围','板块与题材','盘中监控与风险','资金与龙虎榜','个股与自选','资讯公告与事件',
 '选股与策略','持仓与模拟执行','复盘、早报与日志','AI 问答','数据中心','调度、权限与部署'
]);
assert.deepStrictEqual(APP_NAV[0].items.map(item=>item.id),['early-briefing','review','intraday-flow','workbench','trading-day','command','trading']);
for(const item of items){
  assert.equal(typeof LOADERS[item.id],'function',item.id+' has a loader');
  assert.equal(PAGE_TITLES[item.id],item.icon+' '+item.label);
  for(const alias of item.aliases || []) {
    assert.equal(typeof LOADERS[alias],'function',alias+' retains its original loader');
    assert.equal(sidebarRouteByTab[alias],item.id);
  }
}
const prior = 'ai-general ai-stock alist broad-etf-flow capital capital-rt command commentary concept concept3 concept5 daily-pool datasource east fused industry3 industry5 intraday-alert intraday-battle mainforce market-outlook market-radar market-stage monitor multi3 multi5 news notice portfolio qmt-strategy-results quant-workbench recommended research-radar review scheduler screen sector sector-heat sector-movement sector-rotation sentiment sim-trade sina stock-list strategy-backtest strategy-center strong ths trading trading-day trading-v3-candidates trading-v3-hypotheses trading-v3-intraday trading-v3-overview trading-v3-positions xq'.split(' ');
assert.equal(prior.length,56);
assert.deepStrictEqual(Object.keys(sidebarRouteByTab).sort(),[...prior,'workbench','market-overview','market-context','hunter','jq-picks','engineering-acceptance','weekly-strategy','review-deduction','industry-breadth','period-drawdowns','macro-release','global-context','global-futures','seat-observation','early-briefing','intraday-flow','strategy-today'].sort());
assert.match(items.find(item=>item.id==='sim-trade').label,/可操作/);
"""
    result = subprocess.run([shutil.which("node"), "-"], input=harness, text=True, encoding="utf-8", capture_output=True, timeout=10)
    assert result.returncode == 0, result.stderr
    assert "var LAYOUT_OLD" not in script


def test_market_observation_uses_real_trend_and_explicit_style_availability():
    script = _script()
    section = script.split("function marketTrendPayload", 1)[1].split(
        "function loadCommandPage", 1
    )[0]

    assert "'/api/hot-data/market-trend?date='" in section
    assert "['daily', 'weekly', 'monthly']" in section
    for label in ("日线", "周线", "所处位置", "综合判断", "后续观察"):
        assert label in section
    assert "confirmation_status === 'provisional'" in section
    assert "sourceStatus === 'stale'" in section
    assert "retained_history" in section
    assert "保留的当日判断与随后走势" in section
    assert "subsequent_change_pct" in section
    assert "missing_indices" in section
    assert "公式、参数与证据" in section
    for dimension in ("size", "growth_value", "breadth", "rotation"):
        assert "['" + dimension + "'," in section
    assert "data-status=" in section
    assert "item.status === 'partial'" in section
    assert "证据不完整" in section
    assert "days=1" in section
    assert "days=5" in section
    assert "风格窗口对照" in section
    assert "styleSignal.status" in section
    assert "独立证据文本未提供" in section
    assert "switchTab(\\'sector\\')" in section
    assert "switchTab(\\'market-radar\\')" in section


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js unavailable")
def test_market_observation_ignores_slow_responses_for_an_old_selected_date():
    script = _script()
    start = script.index("    function loadSentimentPage(d, c)")
    end = script.index("    function loadCommandPage(d, c)", start)
    loader = script[start:end]
    harness = f"""
const assert = require('assert');
global.window = {{stopMonitorRefresh:function(){{}}}};
const container = {{innerHTML:''}};
const picker = {{value:'2026-09-04'}};
const requests = [];
function el(id) {{ return id === 'datePicker' ? picker : null; }}
function deferred() {{
  let resolve, reject;
  const promise = new Promise((yes, no) => {{ resolve = yes; reject = no; }});
  return {{promise, resolve, reject}};
}}
function request() {{ const item=deferred(); requests.push(item); return item.promise; }}
function fetchJsonWithTimeout() {{ return request(); }}
function fetchRawJsonWithTimeout() {{ return request(); }}
function marketTrendPayload(value) {{ return value; }}
function renderMarketTrendPanel(value) {{ return '<trend>'+String(value.marker||'')+'</trend>'; }}
function renderMarketStyleWindowComparison() {{ return ''; }}
function renderMarketStyleDimensions() {{ return ''; }}
function escHtml(value) {{ return String(value == null ? '' : value); }}
function card() {{ return ''; }}
function fmt(value) {{ return String(value == null ? '' : value); }}
function pct(value) {{ return String(value == null ? '' : value); }}
{loader}
function resolveRun(offset, day, marker) {{
  requests[offset].resolve({{error:'style unavailable', analysis_date:day, style_dimensions:{{}}, theme_analysis:{{}}}});
  requests[offset+1].resolve({{marker:marker, indices:[]}});
  requests[offset+2].resolve({{style_dimensions:{{}}}});
  requests[offset+3].resolve({{style_dimensions:{{}}}});
}}
(async function() {{
  const oldRun = loadSentimentPage('2026-09-04', container);
  picker.value = '2026-09-05';
  const newRun = loadSentimentPage('2026-09-05', container);
  resolveRun(4, '2026-09-05', 'new');
  await newRun;
  const newHtml = container.innerHTML;
  assert.strictEqual(window._marketTrendData.marker, 'new');
  assert.match(newHtml, /2026-09-05/);
  resolveRun(0, '2026-09-04', 'old');
  await oldRun;
  assert.strictEqual(window._marketTrendData.marker, 'new');
  assert.strictEqual(container.innerHTML, newHtml);
  process.stdout.write(JSON.stringify({{status:'PASS'}}));
}})().catch(function(error) {{ console.error(error); process.exit(1); }});
"""
    result = subprocess.run(
        [shutil.which("node") or "node", "-"],
        input=harness,
        text=True,
        capture_output=True,
        check=False,
        encoding="utf-8",
    )
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == {"status": "PASS"}


def test_market_radar_supports_truthful_relation_scopes_and_next_steps():
    script = _script()
    radar = script.split("function loadMarketRadarPage", 1)[1].split(
        "/* ===== 策略与模拟", 1
    )[0]

    for scope in ("all", "watchlist", "holding", "strategy_candidate"):
        assert scope in radar
    assert "scopeQuery" in radar
    assert "relation_context" in radar
    assert "candidate_date" in radar
    assert "部分关系不可用" in radar
    assert "板块关联使用现有概念成分；不可用时退回展示股关系" in radar
    assert "关系不完整" in radar
    assert "概念成员关系不可用，当前筛选可能漏计" in radar
    assert "openStockDetail" in radar
    assert "window.marketRadarAddWatch" in radar
    assert "openTradingModule(\\'trading-v3-candidates\\')" in radar


def test_sector_auto_refresh_preserves_expansion_filters_and_scroll():
    script = _script()
    sector = script.split("/* ===== 板块异动 ===== */", 1)[1].split(
        "function renderJqMinutePanel", 1
    )[0]

    assert "var sectorMoveExpanded = {};" in sector
    assert "sectorMoveGroupBy + ':'" in sector
    assert "data-sector-key" in sector
    assert "sectorMoveExpanded[sectorKey]" in sector
    assert "sectorMoveExpanded[key] = willOpen" in sector
    assert "savedScrollTop" in sector
    assert "scrollRoot.scrollTop = savedScrollTop" in sector
    refresh_body = sector.split("sectorMoveTimer = setInterval", 1)[1]
    assert "sectorMoveFilter = 'all'" not in refresh_body
    assert "sectorMoveGroupBy = 'industry'" not in refresh_body


def test_backtest_page_reuses_the_single_versioned_trading_v3_validation_view():
    script = _script()
    loader = script.split("'strategy-backtest': function (d, c)", 1)[1].split(
        "}\n    };", 1
    )[0]

    assert "loadTradingModulePage(c" in loader
    assert "tradingView:'validation'" in loader
    assert "modulePage:'v3'" in loader
    assert "function loadStrategyBacktestPage" not in script
    assert "function loadSimTradePageLegacy" not in script
    assert "/api/sim-trade/backtest" not in script
    assert "window.simTradeBacktest = function()" in script
    assert "switchTab('strategy-backtest')" in script


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js unavailable")
def test_daily_pool_page_uses_persisted_rank_when_public_scores_are_rounded():
    page = "function loadDailyPoolPage" + _script().split("function loadDailyPoolPage", 1)[1].split(
        "window.selectDailyPoolDate =", 1
    )[0]
    harness = r"""
const assert = require('node:assert/strict');
const window = {};
const escHtml = String;
const escAttr = String;
const rows = [
    {stock_code:'600644', source:'daily_pool', as_of_date:'2026-11-06', score:0.54, payload:{rank_no:26}},
    {stock_code:'600406', source:'daily_pool', as_of_date:'2026-11-06', score:0.54, payload:{rank_no:25}},
    {stock_code:'600410', source:'daily_pool', as_of_date:'2026-11-06', score:0.68, payload:{rank_no:5}},
    {stock_code:'600941', source:'daily_pool', as_of_date:'2026-11-06', score:0.68, payload:{rank_no:4}},
    {stock_code:'600000', source:'daily_pool', as_of_date:'2026-10-19', score:0.50, payload:{}},
    {stock_code:'600001', source:'daily_pool', as_of_date:'2026-10-19', score:0.80, payload:{}},
    {stock_code:'600002', source:'screener', as_of_date:'2026-11-06', score:0.99, payload:{rank_no:1}},
];
const calls = [];
const availableDates = ['2026-11-06', '2026-10-20', '2026-10-19'];
const fetchRawJsonWithTimeout = async path => {
    calls.push(path);
    const requested = new URL(path, 'http://localhost').searchParams.get('daily_pool_date');
    if (requested === '2026-11-05') return {status:'degraded', error:'pool query failed'};
    return {status:'ok', data:rows, selected_date:requested === 'current' ? '2026-11-07' : requested, available_dates:availableDates};
};
""" + page + r"""
const codes = html => [...html.matchAll(/>(\d{6})<\/a>/g)].map(match => match[1]);
(async () => {
    const container = {};
    await loadDailyPoolPage(null, container);
    assert.deepEqual(codes(container.innerHTML), []);
    assert.match(container.innerHTML, /2026-11-07/);
    assert.match(container.innerHTML, /2026-11-06/);
    window._dailyPoolDate = '2026-11-06';
    await loadDailyPoolPage(null, container);
    assert.deepEqual(codes(container.innerHTML), ['600941','600410','600406','600644']);
    assert.match(container.innerHTML, /2026-10-20/);
    window._dailyPoolDate = '2026-10-19';
    await loadDailyPoolPage(null, container);
    assert.deepEqual(codes(container.innerHTML), ['600001','600000']);
    window._dailyPoolDate = '2026-11-05';
    await loadDailyPoolPage(null, container);
    assert.match(container.innerHTML, /pool query failed/);
    assert.deepEqual(calls, [
        '/api/screener/candidates?daily_pool_date=current',
        '/api/screener/candidates?daily_pool_date=2026-11-06',
        '/api/screener/candidates?daily_pool_date=2026-10-19',
        '/api/screener/candidates?daily_pool_date=2026-11-05',
    ]);
})().catch(error => { console.error(error); process.exitCode = 1; });
"""
    result = subprocess.run(
        [shutil.which("node") or "node", "-"], input=harness, text=True,
        encoding="utf-8", capture_output=True, timeout=10,
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js unavailable")
def test_sidebar_search_is_sticky_and_filters_groups():
    css = (Path(__file__).resolve().parents[1] / "server/static/css/style.css").read_text(encoding="utf-8")
    assert ".sidebar-search { position: sticky; top: 0;" in css
    script = _script()
    start = script.index("    window.filterSidebarNav = function")
    end = script.index("    window.toggleNavigation = function", start)
    helpers = script[start:end]
    harness = """
const assert = require('assert');
global.window = {};
const makeClassList = (initial=[]) => {
  const set = new Set(initial);
  return {
    add: c => set.add(c), remove: c => set.delete(c),
    contains: c => set.has(c),
    toggle: (c, force) => force ? set.add(c) : set.delete(c),
  };
};
const makeItem = (tab, text, active=false) => ({
  hidden: false, clicked: 0, textContent: text,
  classList: makeClassList(active ? ['sidebar-item', 'active'] : ['sidebar-item']),
  getAttribute: k => k === 'data-search-text' ? text.toLowerCase() : null,
  click() { this.clicked++; },
});
const makeGroup = (key, items, collapsed=true) => {
  const toggle = { attrs: {}, setAttribute(k, v) { this.attrs[k] = v; } };
  return {
    hidden: false, items, toggle,
    classList: makeClassList(collapsed ? ['sidebar-group', 'collapsed'] : ['sidebar-group']),
    getAttribute: k => k === 'data-group-key' ? key : null,
    querySelectorAll: sel => sel === '.sidebar-item' ? items : [],
    querySelector: sel => sel === '.sidebar-group-toggle' ? toggle : null,
  };
};
const item1 = makeItem('workbench', 'A股大看板 今日工作台 workbench', true);
const item2 = makeItem('industry-breadth', '行业均线宽度 大盘与外围 industry-breadth', false);
const group1 = makeGroup('desk', [item1], false);
const group2 = makeGroup('market', [item2], true);
const clearBtn = { hidden: true };
const emptyEl = { hidden: true };
const input = { value: '', focused: false, focus() { this.focused = true; } };
const sidebar = {
  querySelectorAll: sel => sel === '.sidebar-group' ? [group1, group2] : [],
  querySelector: sel => sel === '.sidebar-item:not([hidden])' ? [item1, item2].find(i => !i.hidden) || null : null,
};
const el = id => ({ sidebar, sidebarSearchClear: clearBtn, sidebarSearchEmpty: emptyEl, sidebarSearchInput: input })[id] || null;
const readSidebarGroupState = () => ({ desk: false, market: true });
""" + helpers + """
window.filterSidebarNav('宽度');
assert.strictEqual(group1.hidden, true);
assert.strictEqual(group2.hidden, false);
assert.strictEqual(group2.classList.contains('collapsed'), false);
assert.strictEqual(item2.hidden, false);
assert.strictEqual(clearBtn.hidden, false);
assert.strictEqual(emptyEl.hidden, true);
window.onSidebarSearchKeydown({ key: 'Enter', preventDefault() {} });
assert.strictEqual(item2.clicked, 1);
window.filterSidebarNav('不存在的菜单');
assert.strictEqual(emptyEl.hidden, false);
window.onSidebarSearchKeydown({ key: 'Escape', preventDefault() {} });
assert.strictEqual(group1.hidden, false);
assert.strictEqual(group2.hidden, false);
assert.strictEqual(group2.classList.contains('collapsed'), true);
assert.strictEqual(clearBtn.hidden, true);
assert.strictEqual(emptyEl.hidden, true);
"""
    result = subprocess.run(
        [shutil.which("node") or "node", "-"], input=harness, text=True,
        encoding="utf-8", capture_output=True, timeout=10,
    )
    assert result.returncode == 0, result.stderr
