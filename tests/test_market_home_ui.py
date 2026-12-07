"""Exercise rendered evidence and refresh boundaries for the market homepage."""

import hashlib
import json
from pathlib import Path
import shutil
import subprocess

import pytest


SCRIPT = Path(__file__).resolve().parents[1] / "server/static/js/market-home.js"


def run_node(body):
    node = shutil.which("node")
    if not node:
        pytest.skip("Node.js unavailable")
    program = "const assert = require('node:assert/strict'); const page = require(" + json.dumps(str(SCRIPT)) + ");\n" + body
    result = subprocess.run([node, "-e", program], capture_output=True, text=True, encoding="utf-8", timeout=10)
    assert result.returncode == 0, result.stdout + result.stderr


def test_drawdown_panel_keeps_formula_samples_and_requested_date():
    run_node(r"""
const date = '2026-11-06';
const snapshot = {status:'available',trade_date:date,as_of:date+'T15:00:00+08:00',as_of_basis:'exchange_close',
    close_drawdowns:{count:1,sample_count:9,expected_sample_count:10,formula:'(最高 - 收盘) / 最高 > 7%',
        rows:[{stock_code:'000001',short_name:'回撤样本',high:100,price:92,drawdown_pct:8}]}};
const html = page.render({snapshot}, date, {});
assert.match(html,/大幅回撤/);
assert.match(html,/回撤样本/);
assert.match(html,/-8\.00%/);
assert.match(html,/有效最高价 9只 \/ 行情样本 10只/);
assert.match(html,/最高 &gt; 7%/);
const wrongDate = page.render({snapshot}, '2026-11-09', {});
assert.doesNotMatch(wrongDate,/回撤样本/);
""");


def test_market_observation_badge_separates_actual_capture_from_source_range():
    run_node(r"""
const date='2026-11-23', captured=date+'T10:30:00+08:00', source=date+'T10:29:01+08:00';
const observation={version:'one',age_basis:'observation',observation_at:captured,source_at:source,
    received_at:captured,state:'fresh',age_seconds:0,fresh_seconds:20,expired_seconds:60};
const liquidity={status:'available',trade_date:date,captured_at:captured,as_of:source,
    source_time_min:source,source_time_max:captured,turnover_median_pct:2.5,volume_ratio_median:1.2,
    turnover_sample_count:5500,volume_sample_count:5500,definition:'采样时60秒内有效贡献样本',observation};
const state={liquidity};
const current=page.render(state,date,{server_time:date+'T10:30:19+08:00'});
assert.match(current,/源报价 2026-11-23T10:29:01/);
assert.match(current,/观察采样时间 2026-11-23 10:30:00/);
assert.match(current,/19秒前/);
assert.doesNotMatch(current,/已过期，保留参考/);
const expired=page.render(state,date,{server_time:date+'T10:31:01+08:00'});
assert.match(expired,/已过期，保留参考/);
assert.match(expired,/61秒前/);
""")


def test_dashboard_distinguishes_current_stale_and_missing_evidence():
    run_node(r"""
const date = '2026-11-06';
const market = {
    status:'available', trade_date:date, data_time:date + ' 10:29:55', timezone:'Asia/Shanghai',
    data_source:'有效行情', freshness_status:'realtime', is_realtime:true,
    up_count:0, flat_count:1, down_count:9, total_count:10, total_amount:100000000,
    heat_percentile:0, heat_percentile_sample_count:19
};
const heatmap = {requested_date:date, trade_date:date,
    concept:{change:{status:'available',rows:[{code:'A',name:'<b>可核验主题</b>',value:-1.25,source:'板块源'}]}}};
const snapshot = {
    status:'partial', trade_date:date, as_of:date, source:'日行情样本', sample_size:10,
    distribution:[{key:'lt_neg_3', label:'跌3%以上', upper:-3, count:6}, {key:'flat', label:'持平', count:1}],
    strong:{up_3pct:0,down_3pct:6},
    indices:[{index_code:'000001.SH', trade_date:date, price:3999.01, change_pct:0, source:'指数日行情'},
        {index_code:'399001.SZ', trade_date:'2026-11-09', price:12345.67, change_pct:1}],
    limit_ladder:{trade_date:date, source:'东财涨停池', scope:'东财收录样本', rows:[{streak:5,count:2}]},
    turnover_coverage:{verified_count:9,sample_size:10},
    liquidity:{turnover_median_pct:2.34,turnover_sample_count:9,volume_ratio5:0.91,volume_sample_count:8},
    rankings:{gainers:[{stock_code:'600001', short_name:'当日股票', trade_date:date, change_pct:0},
        {stock_code:'600002', short_name:'错日排名', trade_date:'2026-11-05', change_pct:20}],
        turnover:[{stock_code:'600003', short_name:'有换手率股票', trade_date:date, turnover_rate:12.34}]}
};
const trend = {source:{table:'指数历史表'}, indices:[{index_code:'000300',data_cutoff:'2026-11-05',
    periods:{daily:{metrics:{close:4600.25,sma20:4500,sma60:4400,sma20_slope_5_pct:0.2}}}}]};
const html = page.render({market,snapshot,trend,heatmap}, date, {server_time:date + ' 10:30:00'});
for (const expected of ['<section class="market-home"', '盘中快照', '延迟 5秒', '行情 2026-11-06 10:29:55',
    '0.0%', '1.00亿', 'P0', '涨跌幅达到 ±3%', '跌3%以上', '分布样本 10只', '所选交易日的异动事件证据待核验',
    '沪深300 · 2026-11-05', '4,600.25', '3,999.01', '指数日行情', '&lt;b&gt;可核验主题&lt;/b&gt;',
    '当日股票', 'data-mh-stock="600001"', '12.34%', '已核验 9/10只', '5板', '东财收录样本',
    'data-mh-tab="market-context"', '换手中位 / 收盘日量比', '2.34% / 0.91倍', '日量比同样本 8只']) assert.ok(html.includes(expected), expected);
assert.doesNotMatch(html, /12,345\.67|未来主题|错日排名|<b>可核验主题|NaN|undefined/);
assert.doesNotMatch(page.render({market,snapshot:{...snapshot,limit_ladder:{...snapshot.limit_ladder,trade_date:'2026-11-05'}}}, date), /5板/);
assert.doesNotMatch(page.render({market}, date), /延迟/);
assert.doesNotMatch(page.render({market}, date, {server_time:date + ' 10:29:54'}), /延迟/);
const later = page.render({market,snapshot,heatmap}, '2026-11-09', {server_time:'2026-11-09 10:30:00'});
assert.match(later, /历史回退/);
assert.match(later, /有效行情/);
assert.doesNotMatch(later, /延迟|跌3%以上|当日股票|可核验主题|2\.34% \/ 0\.91倍/);
""")


def test_board_distribution_survives_failed_aggregate_without_inventing_values():
    run_node(r"""
const date = '2026-11-06';
const snapshot = {status:'partial', trade_date:date, source:'独立分布样本', sample_size:1,
    distribution:[{label:'独立区间', lower:3, count:1}], rankings:{}};
const html = page.render({market:{error:'失败'}, snapshot}, date);
assert.match(html, /独立区间/);
assert.match(html, /独立分布样本/);
assert.match(html, /涨跌家数待核验/);
assert.match(html, /涨跌停证据待核验/);
assert.match(html, /缺少所选交易日可核验的排名/);
assert.doesNotMatch(html, /0\.0%|0\.00亿/);
const invalid = page.render({market:{trade_date:date, up_count:1, flat_count:1, down_count:1, total_count:4}}, date);
assert.match(invalid, /暂无可用涨跌分布/);
assert.doesNotMatch(invalid, /上涨占比 25/);
""")




def test_home_hub_only_claims_accepted_delivery_with_matching_receipt():
    run_node(r"""
const date = '2026-11-06';
const clock = {today:'2026-11-10'};
const attempt = {status:'SUCCESS',stage_name:'qmt_stock_daily_canonical',finished_at:date + ' 15:40:00'};
const overnight = {status:'SUCCESS',stage_name:'target_turnover_snapshot',finished_at:'2026-11-07T01:17:54'};
const finance = {status:'DEGRADED',stage_name:'stock_finance',finished_at:date+' 20:00:00'};
const reviewDates = {dates:[date]};
const delivery = {trade_date:date,status:'PASS',data:{session:{updated_at:date + ' 15:42:00'},attempts:[attempt,overnight,finance]}};
const snapshot = {status:'partial',trade_date:date,as_of:date+' 15:00:00',unavailable_fields:['limit_ladder']};
const html = page.render({reviewDates,delivery,snapshot},date,clock);
for (const text of ['A股大看板','更新时间流','研究日历','信息和数据看板','选股专题','策略跟踪',
    '15:40','股票日线 · 阶段完成','11-07 01:17','换手率快照 · 阶段完成','有复盘记录','data-mh-tab="trading-v3-candidates"']) {
    assert.ok(html.includes(text),text);
}
assert.match(html, /data-mh-date="2026-11-06"[^>]*aria-pressed="true"/);
assert.match(html, /data-mh-date="2026-11-11"[^>]*disabled/);
assert.match(html, /data-mh-tab="datasource"[^>]*>\s*<time[^>]*>20:00<\/time><span>交付<\/span><strong>财务数据 · 部分可用/);
assert.match(html, /data-mh-tab="stock-list"[^>]*>\s*<time[^>]*>15:40<\/time>/);
assert.match(html, /待补：连板梯队/);
assert.match(html, /data-mh-tab="sector" data-mh-view="heat" aria-label="打开行业与板块热度"/);
assert.doesNotMatch(html,/交付已验收|target_turnover_snapshot|qmt_stock_daily_canonical/);
delivery.data.receipt = {schema:'probiga.daily-delivery.v1',status:'PASS',trade_date:date};
assert.match(page.render({reviewDates,delivery},date,clock),/交付已验收/);
assert.doesNotMatch(page.render({reviewDates,delivery},'2026-11-05',clock),/交付已验收|股票日线 · 阶段完成/);
assert.doesNotMatch(page.render({reviewDates,delivery},date,clock,{feed:'复盘'}),/股票日线 · 阶段完成/);
""")


def test_sector_heatmap_uses_exact_signed_samples_and_only_observed_series():
    run_node(r"""
const date = '2026-11-06';
const heatmap = {requested_date:date,trade_date:date,
    concept:{
        change:{status:'available',note:'同日完整来源',rows:[
            {code:'A',name:'正向',value:2.35,source:'可信报价',series:[1,4,2],series_label:'当日分时'},
            {code:'B',name:'负向',value:-1.25,source:'可信报价',series_label:'无数据不画线'},
            {code:'C',name:'持平',value:-0,source:'可信报价',series:[1,null,4]},
            {code:'D',name:'空值主题',value:null}
        ]},
        net_inflow:{status:'available',note:'主力资金口径',rows:[
            {code:'A',name:'资金净流入样本',value:123000000},
            {code:'B',name:'资金净流出样本',value:-25000}
        ]},
        five_day_return:{status:'unavailable',note:'缺少连续窗口',rows:[{code:'C',name:'不可用伪排名',value:10}]}
    },
    industry:{change:{status:'available',rows:[{code:'E',name:'行业行情样本',value:-0.5}]},
        five_day_return:{status:'available',rows:[{code:'E',name:'行业5日样本',value:7.25,series:[1,2,3,5,7.25]}]}}
};
const state = {heatmap};
const quotes = page.render(state,date);
assert.match(quotes, /data-mh-board="concept" data-mh-board-code="A">正向/);
assert.match(quotes, /class="mh-heat-cell mh-up"[^>]*>.*正向.*\+2\.35%/);
assert.match(quotes, /class="mh-heat-cell mh-down"[^>]*>.*负向.*-1\.25%/);
assert.match(quotes, /class="mh-heat-cell mh-neutral"[^>]*>.*持平.*0\.00%/);
assert.match(quotes, /points="0\.00,19\.00 50\.00,1\.00 100\.00,13\.00"/);
assert.equal((quotes.match(/<polyline/g)||[]).length,1);
assert.match(quotes, /可信报价|同日完整来源/);
assert.match(quotes, /当日分时/);
assert.doesNotMatch(quotes, /空值主题|资金净流入样本|不可用伪排名|行业5日样本|无数据不画线|NaN/);
const ranked = page.render(state,date,null,{concept:'net_inflow',industry:'five_day_return'});
for(const value of ['+1.23亿','-2.50万','主力资金口径','行业5日样本','+7.25%']) assert.ok(ranked.includes(value),value);
const unavailable = page.render(state,date,null,{concept:'five_day_return'});
assert.match(unavailable, /暂无可核验的5日涨幅榜数据/);
assert.match(unavailable, /缺少连续窗口/);
assert.doesNotMatch(unavailable, /不可用伪排名/);
const wrongDate = page.render({heatmap:{...heatmap,trade_date:'2026-11-05'}},date);
assert.doesNotMatch(wrongDate, /行业行情样本|可信报价|同日完整来源/);
""")


def test_sector_heatmap_asset_versions_match_served_bytes():
    root = SCRIPT.parents[1]
    index = (root / "index.html").read_text(encoding="utf-8")
    for relative in ("js/market-home.js", "css/market-home.css", "js/ui-shell.js", "js/app.js"):
        digest = hashlib.sha256((root / relative).read_bytes()).hexdigest()[:16]
        assert f"/static/{relative}?v={digest}" in index


def test_standalone_market_overview_renders_only_overview_with_pool_and_holding_risks():
    index = (SCRIPT.parents[1] / "index.html").read_text(encoding="utf-8")
    assert 'id="tab-market-overview"' in index
    run_node(r"""
const date = '2026-12-04';
const market = {
    status: 'available', trade_date: date, data_time: date + ' 15:00:00', timezone: 'Asia/Shanghai',
    data_source: 'sm_stock_kline', freshness_status: 'close', up_count: 460, flat_count: 22, down_count: 5096,
    total_count: 5578, total_amount: 2040089000000
};
const strategyPool = {
    formal_current: true,
    decision_date: date,
    data_date: date,
    data: [{
        stock_code: '002261', short_name: '拓维信息', preferred_strategy_name: '分歧低吸',
        action: 'WAIT', action_reason: '回踩均价观察', ai_score: 88, formal_pool_current: true, trade_date: date
    }]
};
const portfolio = {
    holdingCount: 3,
    risks: [{
        stock_code: '300133', short_name: '华策影视', display_name: '华策影视',
        shares: 8300, sellable_shares: 8300, cur_price: 7.8, cost_price: 9.935,
        profit_pct: -21.49, today_profit: -3984, quote_status: 'closed', quote_trade_date: date,
        holding_news_hits: [{ direction: 'RISK', publish_time: '2026-12-04 10:20', title: '华策影视盘中行业监管传闻承压' }],
        t0_pullback_alert: {
            triggered: true, severity: 'HIGH', advice_short: '先卖做T', suggested_shares: 4100,
            sell_price_range: '7.80–8.13 元', buyback_price_range: '7.61–7.80 元',
            buyback_shares: 4100, first_trigger_time: '10:25', signal_time_label: '首触 10:25 · 最新 15:00',
            reason: '冲高回落触发先卖做T', buyback_note: '参考7.605附近接回'
        }
    }, {
        stock_code: '159915', short_name: '创业板ETF', display_name: '创业板ETF',
        shares: 3900, sellable_shares: 3900, cur_price: 2.37, cost_price: 2.523,
        profit_pct: -6.06, today_profit: -429, quote_status: 'previous_close', quote_trade_date: date,
        t0_pullback_alert: {
            triggered: true, severity: 'HIGH', advice_short: '先卖做T', suggested_shares: 1900,
            sell_price_range: '2.370–2.436 元', buyback_price_range: '2.311–2.370 元',
            buyback_shares: 1900, reason: '高开低走跌破均价'
        }
    }, {
        stock_code: '300115', short_name: '长盈精密', display_name: '长盈精密',
        shares: 1800, sellable_shares: 1800, today_sell_shares: 1700, cur_price: 25.85, cost_price: 28.553,
        profit_pct: -9.47, today_profit: -1200, quote_status: 'fresh', quote_trade_date: date,
        t0_pullback_alert: {
            triggered: false, buyback_triggered: true, action_side: 'BUY',
            buyback_shares: 1700, buyback_price_range: '25.50–25.85 元', buyback_time: '14:35',
            signal_time_label: '企稳 14:35', buyback_reason: '午后回踩支撑后重回分时均价'
        }
    }]
};
const html = page.render({ market, strategyPool, portfolio }, date, {}, {}, { onlyOverview: true });
assert.match(html, /行情概览/);
assert.doesNotMatch(html, /class="mh-hub"/);
assert.match(html, /我的策略票池/);
assert.match(html, /已出最新 · 仅作参考/);
assert.match(html, /拓维信息/);
assert.match(html, /去策略页看明细/);
assert.match(html, /持仓风险/);
assert.match(html, /买卖信号 3 只/);
assert.match(html, /华策影视/);
assert.match(html, /159915/);
assert.match(html, /▼ 建议卖出 4,100 股/);
assert.match(html, /7\.80–8\.13 元/);
assert.match(html, /首触 10:25/);
assert.match(html, /▲ 企稳接回\(买\) 4,100 股/);
assert.match(html, /▲ 建议买入 1,700 股/);
assert.match(html, /25\.50–25\.85 元/);
assert.match(html, /华策影视盘中行业监管传闻承压/);
assert.match(html, /查看理由/);
assert.doesNotMatch(html, /金额 \d/);
assert.match(html, /收盘/);
assert.doesNotMatch(html, /缺行情/);
assert.match(html, /data-mh-spark="300133"/);
assert.match(html, /data-mh-spark="159915"/);
assert.match(html, /data-ai-float="1"/);
assert.match(html, /问预期/);
assert.ok(html.indexOf('持仓风险') < html.indexOf('我的策略票池'), '持仓风险 must appear left/before 我的策略票池');
assert.match(html, /盘后\/盘前预演/);
assert.match(html, /持仓买卖提醒：先卖做T 2 只 · 低吸接回 1 只/);
assert.match(html, /quote\.eastmoney\.com\/sz300133\.html/);
assert.match(html, /quote\.eastmoney\.com\/sz159915\.html/);

const liveMarket = { ...market, freshness_status: 'realtime' };
const liveSnapshot = {
    status: 'partial', trade_date: date, as_of: date + 'T10:15:00+08:00', as_of_basis: 'qmt_snapshot',
    indices: [
        { index_code: '000001.SH', trade_date: date, price: 3618.69, change_pct: -1.24 },
        { index_code: '399006.SZ', trade_date: date, price: 2354.09, change_pct: -4.48 }
    ],
    limit_ladder: {
        trade_date: date, source: '东财涨停池', scope: '东财收录样本',
        rows: [{ streak: 3, count: 1, stocks: ['华映科技'] }],
        streak_members: { '3': [{ stock_code: '000536', short_name: '华映科技' }] }
    }
};
const liveHtml = page.render({ market: liveMarket, snapshot: liveSnapshot, strategyPool, portfolio }, date, { is_intraday: true }, {}, { onlyOverview: true });
assert.match(liveHtml, /盘中实时联动/);
assert.match(liveHtml, /盘中10s实时联动/);
assert.match(liveHtml, /上证 -1\.24%/);
assert.match(liveHtml, /创业板 -4\.48%/);
assert.match(liveHtml, /data-mh-spark="000001\.SH"/);
assert.match(liveHtml, /data-mh-spark="399006\.SZ"/);
assert.match(liveHtml, /data-mh-stock="000536"/);
assert.match(liveHtml, /data-mh-spark="000536"/);
assert.match(liveHtml, /quote\.eastmoney\.com\/sz000536\.html/);
""")




def test_all_seven_indices_show_intraday_quotes_and_visible_source_time_without_breadth():
    run_node(r"""
const date='2026-11-19';
const codes=['000001','399001','399006','000680','000688','000852','000300'];
const snapshot={status:'partial',trade_date:date,as_of:date+'T10:30:00+08:00',as_of_basis:'public_index_snapshot',
    indices:codes.map((index_code,i)=>({index_code,trade_date:date,price:1000+i,change_pct:1.25,
        as_of:date+'T10:29:59+08:00',source:'eastmoney.push2.index',evidence_mode:'LIVE_OBSERVATION'}))};
const html=page.render({snapshot,market:{status:'unavailable'}},date);
assert.equal((html.match(/mh-index-tile/g)||[]).length,7);
assert.equal((html.match(/\+1\.25%/g)||[]).length,7);
assert.equal((html.match(/2026-11-19 10:29:59<\/span>/g)||[]).length,7);
assert.ok(html.includes('盘中指数'));
assert.ok(html.includes('1,006.00'));
""")


def test_turnover_ranking_keeps_its_own_intraday_source_and_timestamp():
    run_node(r"""
const date='2026-11-19';
const snapshot={status:'partial',trade_date:date,as_of:date+'T10:30:00+08:00',as_of_basis:'qmt_snapshot',source:'sm_stock_current',
    ranking_observations:{turnover:{trade_date:date,as_of:date+'T10:29:50+08:00',source:'eastmoney.push2.f8',scope:'东财盘中换手样本'}},
    rankings:{turnover:[{stock_code:'002685',short_name:'华东重机',trade_date:date,turnover_rate:10.32,turnover_rate_source:'eastmoney.push2.f8'}]}};
const html=page.render({snapshot},date);
assert.ok(html.includes('东财盘中换手样本 · 2026-11-19T10:29:50+08:00 · eastmoney.push2.f8'));
assert.ok(html.includes('华东重机'));
assert.ok(html.includes('10.32%'));
""")


def test_intraday_metrics_use_verified_board_when_aggregate_fails():
    run_node(r"""
const date='2026-11-19';
const overview={status:'available',trade_date:date,data_source:'sm_stock_current',scope_label:'已核验行情样本',
    data_time:date+'T10:30:00+08:00',total_count:10,up_count:6,flat_count:1,down_count:3,total_amount:123000000,
    freshness_status:'realtime'};
const snapshot={status:'partial',trade_date:date,as_of:date+'T10:30:00+08:00',market_overview:overview};
const liquidity={status:'available',trade_date:date,as_of:date+'T10:29:50+08:00',turnover_median_pct:2.35,
    turnover_sample_count:9,volume_ratio_median:1.23,volume_sample_count:8,definition:'源端逐股量比中位数'};
const html=page.render({snapshot,market:{status:'unavailable'},liquidity},date);
for(const value of ['上涨占比 60.0%','1.23亿','2.35% / 1.23倍','盘中量比中位','已核验行情样本','10:29:50']) assert.ok(html.includes(value),value);
assert.ok(!html.includes('市场情绪观察待核验'));
assert.ok(!html.includes('涨跌家数待核验'));
const prior={...overview,trade_date:'2026-11-18',data_source:'yesterday_only',up_count:1,flat_count:1,down_count:8};
const current=page.render({snapshot,market:prior,liquidity},date);
assert.ok(current.includes('上涨占比 60.0%'));
assert.ok(!current.includes('yesterday_only'));
assert.ok(!page.render({snapshot,liquidity:{...liquidity,trade_date:'2026-11-18'}},date).includes('2.35% / 1.23倍'));
""")












def test_websocket_push_preserves_dom_history_expiry_and_reconnect():
    result = subprocess.run([shutil.which("node"), str(SCRIPT.parents[2] / "../tests/frontend/market-home-dom.cjs")],
                            capture_output=True, text=True, encoding="utf-8", timeout=20)
    assert result.returncode == 0, result.stdout + result.stderr


def test_websocket_portfolio_alerts_live_update():
    run_node(r"""
const date = '2026-12-04';
const listeners = {};
function makeNode(type = 1, name = 'DIV') {
    const node = {
        nodeType: type, nodeName: name, _html: '', childNodes: [], parentNode: null, isConnected: true, nodeValue: '',
        get firstChild() { return this.childNodes[0] || null; },
        get nextSibling() {
            if (!this.parentNode) return null;
            const list = this.parentNode.childNodes;
            const idx = list.indexOf(this);
            return idx >= 0 && idx + 1 < list.length ? list[idx + 1] : null;
        },
        cloneNode() {
            const c = makeNode(this.nodeType, this.nodeName);
            c.nodeValue = this.nodeValue;
            return c;
        },
        isEqualNode() { return false; },
        getAttributeNames() { return []; },
        hasAttribute() { return false; },
        removeAttribute() {},
        setAttribute() {},
        getAttribute() { return null; },
        addEventListener() {}, removeEventListener() {},
        querySelector() { return null; }, querySelectorAll() { return []; },
        insertBefore(ch, ref) {
            if (ch.parentNode) ch.parentNode.childNodes = ch.parentNode.childNodes.filter(x => x !== ch);
            ch.parentNode = this;
            const idx = ref ? this.childNodes.indexOf(ref) : -1;
            if (idx >= 0) this.childNodes.splice(idx, 0, ch);
            else this.childNodes.push(ch);
            return ch;
        },
        appendChild(ch) { return this.insertBefore(ch, null); },
        set innerHTML(v) {
            this._html = String(v);
            const t = makeNode(3, '#text');
            t.nodeValue = this._html;
            t.parentNode = this;
            this.childNodes = [t];
        },
        get innerHTML() {
            return this.childNodes.length ? this.childNodes.map(c => c.nodeValue || c._html || '').join('') : this._html;
        },
        remove() { if (this.parentNode) this.parentNode.childNodes = this.parentNode.childNodes.filter(c => c !== this); }
    };
    return node;
}
global.document = {
    hidden: false, activeElement: null,
    addEventListener(k, fn) { listeners[k] = fn; },
    removeEventListener(k) { delete listeners[k]; }
};
global.location = new URL('http://unit.test/?tab=market-overview');
const container = makeNode();
const sockets = [];
class FakeSocket {
    constructor(url) { this.url = url; sockets.push(this); }
    close() { this.closed = true; }
}
const loading = page.load(date, container, {
    onlyOverview: true,
    request: async () => ({}),
    clock: () => ({ today: date, active_trade_date: date, is_intraday: true }),
    streamFactory: url => new FakeSocket(url),
    loadDeskExtras: () => {}
});
const sock = sockets[0];
sock.onopen();
sock.onmessage({
    data: JSON.stringify({
        type: 'update',
        trade_date: date,
        server_time: date + 'T10:15:10+08:00',
        components: {
            portfolio_alerts: {
                requested_date: date,
                trade_date: date,
                version: 'ws-10s',
                portfolio: {
                    holdingCount: 1,
                    data: [{
                        stock_code: '300133',
                        short_name: '华策影视',
                        shares: 8300,
                        sellable_shares: 8300,
                        cost_price: 9.935,
                        cur_price: 7.95,
                        profit_pct: -19.98,
                        today_profit: -2739,
                        t0_pullback_alert: {
                            triggered: true,
                            action_side: 'SELL',
                            severity: 'HIGH',
                            suggested_shares: 4100,
                            sell_price_range: '7.95–8.13 元',
                            first_trigger_time: '09:35',
                            as_of: '10:15',
                            reason: '10秒快监控触发：跌破开盘与均价，建议先卖4100股做T。',
                            short_hook: '回落跌破均价'
                        }
                    }],
                    risks: [{
                        stock_code: '300133',
                        short_name: '华策影视',
                        shares: 8300,
                        sellable_shares: 8300,
                        cost_price: 9.935,
                        cur_price: 7.95,
                        profit_pct: -19.98,
                        today_profit: -2739,
                        t0_pullback_alert: {
                            triggered: true,
                            action_side: 'SELL',
                            severity: 'HIGH',
                            suggested_shares: 4100,
                            sell_price_range: '7.95–8.13 元',
                            first_trigger_time: '09:35',
                            as_of: '10:15',
                            reason: '10秒快监控触发：跌破开盘与均价，建议先卖4100股做T。',
                            short_hook: '回落跌破均价'
                        }
                    }]
                }
            }
        }
    })
});
loading.then(() => {
    assert.match(container.innerHTML, /华策影视/);
    assert.match(container.innerHTML, /建议卖出 4,100 股/);
    assert.match(container.innerHTML, /7\.95–8\.13 元/);
    assert.match(container.innerHTML, /盘中10s实时联动/);
    // Mismatched date payload must be ignored without clobbering current portfolio.
    sock.onmessage({
        data: JSON.stringify({
            type: 'update',
            trade_date: date,
            server_time: date + 'T10:15:20+08:00',
            components: {
                portfolio_alerts: {
                    requested_date: '2026-12-03',
                    trade_date: '2026-12-03',
                    version: 'stale',
                    portfolio: { holdingCount: 0, data: [], risks: [] }
                }
            }
        })
    });
    assert.match(container.innerHTML, /华策影视/);
    page.stop();
});

const lunchRow = { stock_code: '300133', short_name: '华策影视', shares: 8300, sellable_shares: 8300, cost_price: 9.935, cur_price: 7.54, profit_pct: -24.11 };
const lunchHtml = page.render({ market: { status: 'unavailable' }, portfolio: { holdingCount: 1, data: [lunchRow], risks: [lunchRow] } }, date, { is_intraday: false, phase: 'midday_break' }, {}, { onlyOverview: true });
assert.match(lunchHtml, /午间休市 · 2026-12-04/);
assert.match(lunchHtml, /午间休市 · 13:00续10s监控/);
assert.doesNotMatch(lunchHtml, /盘后\/盘前预演/);
""")
