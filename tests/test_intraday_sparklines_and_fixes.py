# -*- coding: utf-8 -*-
import json
import re
import shutil
import subprocess
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

import pytest
from sqlalchemy import create_engine, event, text
from sqlalchemy.pool import StaticPool


ROOT = Path(__file__).resolve().parents[1]


def _sqlite_engine():
    engine = create_engine(
        "sqlite+pysqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )

    @event.listens_for(engine, "connect")
    def _register_regexp(dbapi_conn, _record):
        dbapi_conn.create_function(
            "REGEXP",
            2,
            lambda expr, item: 1 if (item is not None and re.search(expr, str(item))) else 0,
        )

    return engine


def test_market_radar_sector_breadth_uses_constituent_change_ratio_not_zscore():
    from biz.market_radar.core import MarketRadarEngine

    engine = MarketRadarEngine(None, {"min_sector_members": 3, "sector_limit": 50})
    engine._sectors = {
        "CONCEPT:FALL": {
            "sector_code": "CONCEPT:FALL",
            "sector_name": "普跌概念",
            "sector_type": "concept",
            "members": {"000001", "000002", "000003", "000004"},
        },
        "CONCEPT:RISE": {
            "sector_code": "CONCEPT:RISE",
            "sector_name": "走强概念",
            "sector_type": "concept",
            "members": {"000005", "000006", "000007", "000008"},
        },
    }
    quotes = [
        {"stock_code": "000001", "short_name": "跌A", "score": 32.0, "direction": "DOWN", "change_pct": -1.5, "amount_delta": 50, "five_pressure": 0},
        {"stock_code": "000002", "short_name": "跌B", "score": 28.0, "direction": "DOWN", "change_pct": -2.1, "amount_delta": 40, "five_pressure": 0},
        {"stock_code": "000003", "short_name": "跌C", "score": 25.0, "direction": "DOWN", "change_pct": -0.8, "amount_delta": 30, "five_pressure": 0},
        {"stock_code": "000004", "short_name": "跌D", "score": 22.0, "direction": "DOWN", "change_pct": -1.2, "amount_delta": 20, "five_pressure": 0},
        {"stock_code": "000005", "short_name": "涨A", "score": 45.0, "direction": "UP", "change_pct": 4.2, "amount_delta": 80, "five_pressure": 10},
        {"stock_code": "000006", "short_name": "涨B", "score": 38.0, "direction": "UP", "change_pct": 2.5, "amount_delta": 60, "five_pressure": 5},
        {"stock_code": "000007", "short_name": "涨C", "score": 24.0, "direction": "UP", "change_pct": 1.1, "amount_delta": 40, "five_pressure": 3},
        {"stock_code": "000008", "short_name": "涨D", "score": -12.0, "direction": "DOWN", "change_pct": -0.3, "amount_delta": 10, "five_pressure": -2},
    ]
    sectors = engine._build_sectors(quotes, datetime(2026, 12, 4, 15, 0))
    by_code = {row["sector_code"]: row for row in sectors}

    assert by_code["CONCEPT:FALL"]["breadth_pct"] == 0.0
    assert by_code["CONCEPT:FALL"]["direction"] == "DOWN"
    assert by_code["CONCEPT:FALL"]["avg_change_pct"] < 0

    assert by_code["CONCEPT:RISE"]["breadth_pct"] == 75.0
    assert by_code["CONCEPT:RISE"]["direction"] == "UP"
    assert by_code["CONCEPT:RISE"]["avg_change_pct"] > 0


def test_market_radar_closed_session_marks_latest_close_not_stale():
    from zoneinfo import ZoneInfo
    from server.api.routers import market_radar

    closed_now = datetime(2026, 12, 6, 11, 30, tzinfo=ZoneInfo("Asia/Shanghai"))
    with patch.object(market_radar, "_radar_now", return_value=closed_now), \
         patch.object(market_radar, "authoritative_closed_trade_date", return_value="2026-12-04"):
        close_rows = [{"snapshot_at": "2026-12-04 15:00:04", "stock_code": "000001"}]
        fresh_close = market_radar._apply_radar_freshness(None, close_rows)
        assert fresh_close["data_status"] == "closed"
        assert close_rows[0]["stale"] is False
        assert close_rows[0]["freshness_status"] == "closed"

        old_rows = [{"snapshot_at": "2026-07-20 04:06:28", "stock_code": "000001"}]
        old_jul = market_radar._apply_radar_freshness(None, old_rows)
        assert old_jul["data_status"] == "stale"
        assert old_rows[0]["stale"] is True


def test_stock_sparklines_and_hunter_watch_endpoints():
    from server.api.routers import hot_data
    from server.common import minute_data

    engine = _sqlite_engine()
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE sm_stock_kline (stock_code TEXT, trade_date TEXT, k_type INTEGER, adjust_type INTEGER, close REAL, pre_close REAL, change_pct REAL, amount REAL)"))
        conn.execute(text("CREATE TABLE sm_stock_current (stock_code TEXT, short_name TEXT, price REAL, change_pct REAL, snapshot_at TEXT)"))
        conn.execute(text("CREATE TABLE sm_stock_minute (stock_code TEXT, trade_date TEXT, trade_time TEXT, data_source TEXT, price REAL)"))
        conn.execute(text("CREATE TABLE si_all_code (stock_code TEXT, short_name TEXT)"))
        conn.execute(text("CREATE TABLE st_recommended_run_history (id INTEGER PRIMARY KEY, trade_date TEXT, status TEXT, done_count INTEGER, total INTEGER, passed INTEGER, market_mood_score REAL, message TEXT, published_at TEXT)"))
        conn.execute(text("CREATE TABLE st_recommended_stocks (pick_date TEXT, publication_status TEXT, stock_code TEXT)"))
        conn.execute(text("CREATE TABLE stock_analysis_result (analysis_date TEXT, stock_code TEXT, stock_name TEXT, short_term_score REAL, capital_score REAL, technical_score REAL, event_risk_level TEXT, recommend_status TEXT, chase_risk_status TEXT, recommend_reason TEXT)"))

        conn.execute(text("INSERT INTO si_all_code VALUES ('000034', '神州数码')"))
        conn.execute(text("INSERT INTO sm_stock_current VALUES ('000034', '神州数码', 28.71, 1.34, '2026-12-04 15:00:04')"))
        for idx, px in enumerate([28.10, 28.35, 28.50, 28.42, 28.71]):
            conn.execute(text("INSERT INTO sm_stock_minute VALUES ('000034', '2026-12-04', :tm, 'qmt_datadir', :px)"), {"tm": f"2026-12-04 09:{30+idx:02d}:00", "px": px})

        for d_idx, px in enumerate([2.40, 2.45, 2.52]):
            conn.execute(text("INSERT INTO sm_stock_kline VALUES ('159915', :td, 1, 0, :px, 2.42, -1.2, 50000000)"), {"td": f"2026-12-0{d_idx+2}", "px": px})
        conn.execute(text("INSERT INTO sm_stock_kline VALUES ('000034', '2026-12-04', 1, 0, 28.71, 28.33, 1.34, 7265000000)"))

        conn.execute(text("INSERT INTO st_recommended_run_history VALUES (1, '2026-12-04', 'done', 5578, 5578, 0, 2.5, '完成', '2026-12-04 16:00:00')"))
        conn.execute(text("INSERT INTO st_recommended_run_history VALUES (2, '2026-12-02', 'done', 5578, 5578, 80, 62.0, '完成', '2026-12-02 16:00:00')"))
        conn.execute(text("INSERT INTO st_recommended_stocks VALUES ('2026-12-02', 'ACTIVE', '300115')"))
        conn.execute(text("INSERT INTO stock_analysis_result VALUES ('2026-12-04', '000034', '', 82.3, 76.0, 81.0, 'LOW', 'ALLOW', 'PASS', '资金回流支撑')"))

    with patch.object(hot_data, "_cache_get", return_value=None), \
         patch.object(hot_data, "_cache_set", return_value=None), \
         patch.object(hot_data, "_read_sql", side_effect=lambda sql, params=None: [dict(r._mapping) for r in engine.connect().execute(text(sql), params or {})]), \
         patch.object(hot_data, "get_kline_engine", return_value=engine), \
         patch.object(minute_data, "get_minute_engine", return_value=engine), \
         patch.object(hot_data, "_fetch_eastmoney_trends", return_value=None):
        sp = hot_data.stock_sparklines(codes="000034,159915", trade_date="2026-12-04")
        assert sp["trade_date"] == "2026-12-04"
        assert sp["items"]["000034"]["kind"] == "intraday"
        assert len(sp["items"]["000034"]["points"]) == 5
        assert sp["items"]["159915"]["kind"] == "daily_10d"
        assert len(sp["items"]["159915"]["points"]) == 3

        hw = hot_data.hunter_watch(trade_date="2026-12-04", limit=5)
        assert hw["research_only"] is True
        assert hw["run_summary"]["done_count"] == 5578
        assert hw["latest_nonempty_date"] == "2026-12-02"
        assert hw["research_candidates"][0]["short_name"] == "神州数码"
        assert hw["research_candidates"][0]["price"] == 28.71


def test_trading_v2_intraday_summary_projects_readonly_quotes_when_v2_table_empty():
    from server.trading_v2.repository import TradingV2ReadRepository

    engine = _sqlite_engine()
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE st_intraday_market_state_v2 (state_id TEXT, observed_at TEXT, created_at TEXT)"))
        conn.execute(text("CREATE TABLE sm_stock_kline(trade_date TEXT, k_type INT, adjust_type INT, change_pct REAL)"))
        conn.execute(text("CREATE TABLE sm_stock_current (stock_code TEXT, short_name TEXT, price REAL, change_pct REAL, amount REAL, snapshot_at TEXT, data_source TEXT)"))
        conn.execute(text("CREATE TABLE st_qmt_realtime_sync_receipt_v2 (id INTEGER PRIMARY KEY, expected_count INTEGER, observed_count INTEGER, coverage REAL, source_provider TEXT)"))
        conn.execute(text("CREATE TABLE st_user_portfolio (id INTEGER PRIMARY KEY, stock_code TEXT, short_name TEXT, shares INTEGER, cost_price REAL)"))

        conn.execute(text("INSERT INTO sm_stock_current VALUES ('300133', '华策影视', 7.80, -5.20, 1200000000, '2026-12-04 15:00:04', 'gj_big_qmt_inner')"))
        conn.execute(text("INSERT INTO sm_stock_current VALUES ('002261', '拓维信息', 32.36, 4.79, 11310000000, '2026-12-04 15:00:04', 'gj_big_qmt_inner')"))
        conn.execute(text("INSERT INTO st_qmt_realtime_sync_receipt_v2 VALUES (1, 5581, 5581, 1.0, 'GJ_BIG_QMT_INNER')"))
        conn.execute(text("INSERT INTO st_user_portfolio VALUES (1, '300133', '华策影视', 8300, 9.935)"))

    repo = TradingV2ReadRepository(engine)
    with patch("server.common.current_data.get_current_engine", return_value=engine), \
         patch("server.common.kline_data.get_kline_engine", return_value=engine):
        summary = repo.intraday_summary(account_id="PAPER_V2_DEFAULT", limit=20)
    assert summary["automatic_real_order_submission"] is False
    assert summary["current_realtime_state"]["actionable"] is False
    assert summary["latest_historical_snapshot"]["observed_count"] == 2
    actions = {row["stock_code"]: row["action"] for row in summary["decisions"]}
    assert actions["300133"] == "RISK_ALERT"
    assert actions["002261"] == "OBSERVE_ONLY"


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js unavailable")
def test_frontend_sparkline_alert_battle_and_v3_intraday_rendering(tmp_path):
    app_js = (ROOT / "server/static/js/app.js").read_text(encoding="utf-8")
    v3_js = (ROOT / "server/static/js/trading-v3.js").read_text(encoding="utf-8")

    # 1. Test renderSparklineSvg + normalizeSparkKey
    spark_slice = app_js[app_js.index("    var SPARK_CLIENT_CACHE = {};"):app_js.index("    function tableHeadHtml(")]
    # 2. Test trading-v3 renderIntraday renders closed-session decisions + v3-spark-cell
    fn_start = v3_js.index("  var v3SparkCache={};")
    fn_end = v3_js.index("  function renderPortfolio(){")
    v3_slice = v3_js[fn_start:fn_end]

    runner = tmp_path / "intraday_ui_checks.cjs"
    runner.write_text(
        r"""
const assert = require('node:assert/strict');
const vm = require('node:vm');

function escAttr(v) { return String(v == null ? '' : v); }
function escHtml(v) { return String(v == null ? '' : v); }
function fmtPrice(v) { return Number(v).toFixed(2); }
function pct(v) { const n = Number(v); return (n >= 0 ? '+' : '') + n.toFixed(2) + '%'; }

const appCtx = { escAttr, escHtml, fmtPrice, pct, isTradingTime: () => false, currentDateValue: () => '2026-12-04' };
vm.runInNewContext(SPARK_SLICE, appCtx);
assert.equal(appCtx.normalizeSparkKey('1.SH'), '000001.SH');
assert.equal(appCtx.normalizeSparkKey('300133'), '300133');
const svgIntra = appCtx.renderSparklineSvg({ kind: 'intraday', trade_date: '2026-12-04', pre_close: 10.0, points: [10.0, 10.2, 10.4], change_pct: 4.0, high: 10.4, low: 10.0 }, '300133', '华策影视');
assert.equal(svgIntra.tone, 'is-up');
assert.match(svgIntra.html, /<svg[^>]*>.*<line.*<polyline/);
const svg10d = appCtx.renderSparklineSvg({ kind: 'daily_10d', trade_date: '2026-12-04', pre_close: 2.5, points: [2.6, 2.5, 2.4], change_pct: -3.8 }, '159915', '创业板ETF');
assert.equal(svg10d.tone, 'is-down');
assert.match(svg10d.html, /10日/);

const els = {};
const mkEl = () => ({ innerHTML: '', textContent: '', className: '' });
for (const id of ['intradayStatus', 'intradayCount', 'intradayFacts', 'intradayEvidence', 'intradayHistoricalFacts', 'intradayRows']) {
  els[id] = mkEl();
}
const v3Ctx = {
  el: (id) => els[id],
  esc: (s) => String(s == null ? '' : s),
  num: (v, d) => (v == null ? '—' : Number(v).toFixed(d == null ? 2 : d)),
  pct: (v, d) => (v == null ? '—' : Number(v).toFixed(d == null ? 2 : d) + '%'),
  fractionPct: (v, d) => (v == null ? '—' : (Number(v) * 100).toFixed(d == null ? 2 : d) + '%'),
  ratio: (v) => (v == null ? '—' : Number(v).toFixed(2)),
  pnlClass: (v) => Number(v) > 0 ? 'pnl-gain' : (Number(v) < 0 ? 'pnl-loss' : ''),
  displayDateTime: (v) => String(v || '—').replace('T', ' '),
  snapshotAge: () => 3600,
  ageText: () => '1小时前',
  sourceName: (s) => s || '国金QMT',
  security: (c, n) => n + '(' + c + ')',
  reason: (r) => r,
  fact: (k, v) => k + ':' + v + ';',
  emptyFor: (_k, _c, t) => t,
  state: {
    requestedDate: '2026-12-04',
    intraday: {
      status: 'historical',
      current_realtime_state: { status: 'MARKET_CLOSED', reason: '非连续竞价时段', snapshot: {} },
      latest_historical_snapshot: { observed_at: '2026-12-04 15:00:04', state: '偏弱防守', source_provider: 'gj_big_qmt_inner', coverage: 1.0, observed_count: 5581, expected_count: 5581, evidence: ['全市场上涨家数 460/5581'] },
      decisions: [{ stock_code: '300133', short_name: '华策影视', theme_name: '我的持仓', role: '持仓预警', action: 'RISK_ALERT', current_price: 7.80, current_return_pct: -5.2, relative_strength_pct: -3.1, theme_positive_breadth_pct: 8.2, reason_code: '持仓风险', observed_at: '2026-12-04 15:00:04' }]
    }
  }
};
vm.runInNewContext(V3_SLICE + '; renderIntraday();', v3Ctx);
assert.match(els.intradayRows.innerHTML, /华策影视/);
assert.match(els.intradayRows.innerHTML, /data-v3-spark="300133"/);
assert.match(els.intradayFacts.innerHTML, /5581 \/ 5581/);
assert.equal(els.intradayCount.textContent, '1 条');
""".replace("SPARK_SLICE", json.dumps(spark_slice)).replace("V3_SLICE", json.dumps(v3_slice)),
        encoding="utf-8",
    )
    res = subprocess.run([shutil.which("node"), str(runner)], capture_output=True, text=True, encoding="utf-8", timeout=20)
    assert res.returncode == 0, res.stdout + res.stderr

    # Verify asset version hashes & readability assertions in app.js
    assert "actionTitle = candidateRows.length" in app_js and "今日空仓防守" in app_js
    assert "ratioPct(row.positive_breadth_pct)" in app_js
    assert "toLowerCase()" in app_js and "市场转折" in app_js and "初步信号" in app_js
    assert "hunter-watch-banner" in app_js and "/hot-data/hunter-watch" in app_js


def test_minute_fallback_raw_identity_and_distinct_failure(monkeypatch):
    from datetime import datetime
    from types import SimpleNamespace
    from server.api.routers import hot_data as api
    monkeypatch.setattr(api, "minute_source_info", lambda: "db")
    monkeypatch.setattr(api, "get_stock_minute_prices", lambda *a: [])
    monkeypatch.setattr(api, "_now_shanghai_naive", lambda: datetime(2026, 12, 21, 11))
    calls = []
    payload = {"data": {"code": "600001", "market": 1, "trends": ["2026-12-21 10:30,10,11,11,10,3,3300,11"]}}
    def response(*args, **kw):
        calls.append(kw["params"]["secid"])
        return SimpleNamespace(raise_for_status=lambda: None, json=lambda: payload)
    monkeypatch.setattr("requests.get", response)
    def read():
        return api.stock_minute("600001", "2026-12-21")
    assert api.stock_minute("600001", "2026-12-18")["total"] == 0 and not calls
    assert read()["data"][0]["price"] == 11 and calls == ["1.600001"]
    payload["data"]["code"] = "600002"
    assert read()["error"]
    payload["data"]["code"] = "600001"
    payload["data"]["trends"].append("2026-12-22 10:30,10,11,11,10,3,3300,11")
    assert read()["error"]
    payload["data"]["trends"] = []
    assert read()["total"] == 0 and "error" not in read()
    monkeypatch.setattr("requests.get", lambda *a, **k: (_ for _ in ()).throw(TimeoutError("source timeout")))
    assert "source timeout" in read()["error"]


def test_minute_fallback_market_clock(monkeypatch):
    from datetime import datetime
    from types import SimpleNamespace
    from server.api.routers import hot_data as api
    assert api._eastmoney_secid("920000")[0] == "0.920000"
    monkeypatch.setattr(api, "minute_source_info", lambda: "db")
    monkeypatch.setattr(api, "get_stock_minute_prices", lambda *a: [])
    monkeypatch.setattr(api, "_now_shanghai_naive", lambda: datetime(2026, 12, 21, 13))
    for stamp in ("03:15", "11:45", "14:00"):
        data = {"code": "600001", "trends": [f"2026-12-21 {stamp},10,11,11,10,3,3300,11"]}
        monkeypatch.setattr("requests.get", lambda *a, **kw: SimpleNamespace(
            raise_for_status=lambda: None, json=lambda: {"data": data}))
        assert api.stock_minute("600001", "2026-12-21")["error"]
