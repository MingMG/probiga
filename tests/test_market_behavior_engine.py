"""Regression & integration tests for P0-P3 Market Behavior Engine, LHB Attribution & UI."""
from __future__ import annotations

import json
import subprocess
from datetime import date, timedelta
from pathlib import Path
from unittest.mock import patch

import pytest
from sqlalchemy import create_engine, text

from server.api.routers import hot_data
from server.engine.market_behavior_engine import (
    batch_regulatory_anomaly_map,
    benchmark_index_for_stock,
    build_market_behavior_context,
    classify_capacity_tier,
    classify_funding_calendar_tags,
    evaluate_regulatory_anomaly,
)

REPO_ROOT = Path(__file__).resolve().parents[1]


# ---------------------------------------------------------------------------
# P0-1: Institutional LHB attribution & multi-reason deduplication
# ---------------------------------------------------------------------------
def test_p0_1_lhb_institutional_attribution_never_misattributes_non_inst():
    """Non-institutional LHB net must NEVER be reported as institutional net buy."""
    captured_sqls: list[str] = []

    def fake_read_sql(sql: str, params=None):
        captured_sqls.append(sql)
        if "st_a_list_info" in sql:
            # Zero exact institutional seats on this stock
            return []
        if "st_a_list_daily" in sql:
            return [
                {"trade_date": "2026-12-30", "a_net_amount": 8.0e7, "a_amount": 3.0e8},
                {"trade_date": "2026-12-30", "a_net_amount": 6.0e7, "a_amount": 2.0e8},
            ]
        return []

    with patch.object(hot_data, "_read_sql", side_effect=fake_read_sql):
        res = hot_data._read_lhb_institutional_summary("000938", "2026-12-31")

    assert res["lhb_days"] == 1
    assert res["lhb_total_net_buy"] == pytest.approx(8.0e7)
    assert res["inst_days"] == 0
    assert res["inst_seat_count"] == 0
    assert res["inst_net_buy"] == 0.0
    # Must enforce strict causality (<= :td) on both tables
    assert all("trade_date <= :td" in s for s in captured_sqls)
    assert any("operate_name IN ('机构专用', '机构', '机构投资者')" in s for s in captured_sqls)


def test_p0_1_lhb_institutional_deduplicates_overlapping_reasons():
    """Same-day multi-reason LHB rows keep the largest gross reason, preserving multiple seats within it."""
    def fake_read_sql(sql: str, params=None):
        if "st_a_list_info" in sql:
            return [
                # Reason A (larger total gross 1.5e8, two institutional seats: +5e7 and -1e7 => +4e7)
                {"trade_date": "2026-12-31", "reason": "日振幅达15%", "operate_name": "机构专用", "a_buy_amount": 8e7, "a_sell_amount": 3e7, "a_net_amount": 5e7},
                {"trade_date": "2026-12-31", "reason": "日振幅达15%", "operate_name": "机构专用", "a_buy_amount": 1.5e7, "a_sell_amount": 2.5e7, "a_net_amount": -1e7},
                # Reason B (overlapping smaller gross 5e7 => must be ignored to avoid double counting)
                {"trade_date": "2026-12-31", "reason": "涨幅偏离7%", "operate_name": "机构专用", "a_buy_amount": 4e7, "a_sell_amount": 1e7, "a_net_amount": 3e7},
            ]
        return [{"trade_date": "2026-12-31", "a_net_amount": 9e7, "a_amount": 4e8}]

    with patch.object(hot_data, "_read_sql", side_effect=fake_read_sql):
        res = hot_data._read_lhb_institutional_summary("300502", "2026-12-31")

    assert res["inst_days"] == 1
    assert res["inst_seat_count"] == 2
    assert res["inst_net_buy"] == pytest.approx(4.0e7)


# ---------------------------------------------------------------------------
# P0-2: Board-matched 10d (+100%) / 30d (+200%) severe regulatory anomaly
# ---------------------------------------------------------------------------
def test_p0_2_regulatory_anomaly_board_benchmarks_and_thresholds():
    assert benchmark_index_for_stock("688489") == ("000688", "科创50")
    assert benchmark_index_for_stock("300369") == ("399006", "创业板指")
    assert benchmark_index_for_stock("600519") == ("000001", "上证指数")
    assert benchmark_index_for_stock("000938") == ("399001", "深证成指")

    # Benchmark subtraction keeps 105% - 10% = 95% in DANGER, not TRIGGERED
    ev_danger = evaluate_regulatory_anomaly("000938", ret_10d=105.0, ret_30d=110.0, bench_ret_10d=10.0, bench_ret_30d=5.0)
    assert ev_danger["level"] == "DANGER"
    assert ev_danger["dev_10d"] == 95.0
    assert ev_danger["headroom_10d"] == 5.0
    assert ev_danger["has_risk"] is True

    # 30d deviation >= 200% triggers severe anomaly
    ev_trig30 = evaluate_regulatory_anomaly("688489", ret_10d=60.0, ret_30d=237.2, bench_ret_10d=2.0, bench_ret_30d=8.0)
    assert ev_trig30["level"] == "TRIGGERED"
    assert ev_trig30["dev_30d"] == pytest.approx(229.2, abs=0.2)
    assert "严重异动" in ev_trig30["label"]

    # Watch & Safe levels
    ev_watch = evaluate_regulatory_anomaly("000888", ret_10d=71.2, ret_30d=110.0, bench_ret_10d=1.2, bench_ret_30d=2.0)
    assert ev_watch["level"] == "WATCH"
    ev_safe = evaluate_regulatory_anomaly("600000", ret_10d=12.0, ret_30d=25.0, bench_ret_10d=1.0, bench_ret_30d=3.0)
    assert ev_safe["level"] == "SAFE"
    assert ev_safe["has_risk"] is False


# ---------------------------------------------------------------------------
# P1: Funding Calendar & Capacity Tiering
# ---------------------------------------------------------------------------
def test_p1_funding_calendar_and_capacity_tiers():
    # Build synthetic open trading dates across New Year, Spring Festival, Q1 end, April earnings
    cal = [
        date(2026, 12, 29),
        date(2026, 12, 30),
        date(2026, 12, 31),
        date(2027, 1, 4),   # 4-day New Year gap
        date(2027, 1, 15),  # earnings window starts
        date(2027, 2, 4),
        date(2027, 2, 5),   # pre Spring Festival T-1
        date(2027, 2, 15),  # 10-day Spring Festival gap -> post T+1
        date(2027, 3, 30),
        date(2027, 3, 31),  # quarter end
        date(2027, 4, 1),   # month start
        date(2027, 4, 20),  # April earnings window
    ]
    tags_nye = classify_funding_calendar_tags(cal, 2)
    assert "pre_new_year_t1" in tags_nye
    assert "month_end_1" in tags_nye
    assert "quarter_end_3d" in tags_nye
    assert "year_end_3d" in tags_nye

    tags_ny_open = classify_funding_calendar_tags(cal, 3)
    assert "post_new_year_t1" in tags_ny_open
    assert "month_start_1" in tags_ny_open

    tags_pre_sf = classify_funding_calendar_tags(cal, 6)
    assert "pre_spring_festival_t1" in tags_pre_sf
    assert "pre_major_holiday_3d" in tags_pre_sf

    tags_post_sf = classify_funding_calendar_tags(cal, 7)
    assert "post_spring_festival_t1" in tags_post_sf
    assert "post_major_holiday_3d" in tags_post_sf

    assert "earnings_window" in classify_funding_calendar_tags(cal, 4)
    assert "quarter_end_3d" in classify_funding_calendar_tags(cal, 9)
    assert "earnings_window" in classify_funding_calendar_tags(cal, 11)

    assert classify_capacity_tier(0.72) == "lt_0.8T"
    assert classify_capacity_tier(0.95) == "0.8T_1.0T"
    assert classify_capacity_tier(1.31) == "1.0T_1.5T"
    assert classify_capacity_tier(1.75) == "1.5T_2.0T"
    assert classify_capacity_tier(2.15) == "ge_2.0T"


# ---------------------------------------------------------------------------
# P1+P2+P3 Full Engine Integration on In-Memory SQLite + Node UI Render Check
# ---------------------------------------------------------------------------
def _create_sqlite_fixture():
    eng = create_engine("sqlite:///:memory:")
    with eng.begin() as c:
        c.execute(text("CREATE TABLE si_trade_calendar (trade_date TEXT, trade_status INT)"))
        c.execute(text("CREATE TABLE sm_index_kline (index_code TEXT, trade_date TEXT, k_type INT, close REAL)"))
        c.execute(text(
            "CREATE TABLE sm_stock_kline ("
            "stock_code TEXT, short_name TEXT, trade_date TEXT, k_type INT, adjust_type INT, "
            "open REAL, high REAL, low REAL, close REAL, pre_close REAL, amount REAL, change_pct REAL)"
        ))
        c.execute(text(
            "CREATE TABLE sm_etf_kline ("
            "etf_code TEXT, trade_date TEXT, k_type INT, adjust_type INT, close REAL, change_pct REAL, amount REAL)"
        ))
        c.execute(text(
            "CREATE TABLE sm_stock_capital_flow_daily ("
            "stock_code TEXT, trade_date TEXT, main_net_inflow REAL, sm_net_inflow REAL)"
        ))
        c.execute(text(
            "CREATE TABLE st_a_list_info ("
            "trade_date TEXT, stock_code TEXT, operate_name TEXT, reason TEXT, "
            "a_buy_amount REAL, a_sell_amount REAL, a_net_amount REAL)"
        ))
        c.execute(text(
            "CREATE TABLE si_notice_eastmoney ("
            "stock_code TEXT, notice_date TEXT, title TEXT, association_validated INT)"
        ))
        c.execute(text("CREATE TABLE st_securities_margin (trade_date TEXT, rzye REAL, rzrqye REAL)"))
        c.execute(text("CREATE TABLE st_stock_lifting_last_month (stock_code TEXT, lift_date TEXT, amount REAL)"))

        # 31 trading days ending 2026-12-31 + next trading day 2027-01-04 (must NOT leak!)
        base = date(2026, 11, 16)
        trading_days = []
        cur = base
        while len(trading_days) < 31:
            if cur.weekday() < 5:
                trading_days.append(cur)
            cur += timedelta(days=1)
        # Override last day to exact 2026-12-31 for New Year Eve test
        trading_days[-1] = date(2026, 12, 31)
        next_day = date(2027, 1, 4)

        for d in trading_days + [next_day]:
            c.execute(text("INSERT INTO si_trade_calendar VALUES (:d, 1)"), {"d": d.isoformat()})
            for ic in ("000001", "399001", "399006", "000688"):
                c.execute(
                    text("INSERT INTO sm_index_kline VALUES (:ic, :d, 1, :cl)"),
                    {"ic": ic, "d": d.isoformat(), "cl": 3000.0},
                )

        # Insert stocks across 31 days:
        # 1) 688489: surges +9% daily for last 10 days => +136% 10d => TRIGGERED!
        # 2) 000938: normal core stock (+2% today)
        # 3) 600100: 4-day ZT streak leader
        # 4) 002001: broken-ZT & crash stock on 2026-12-31
        for i, d in enumerate(trading_days):
            ds = d.isoformat()
            is_last = (i == len(trading_days) - 1)
            # 688489
            chg_a = 9.0 if i >= len(trading_days) - 10 else 0.5
            c.execute(
                text("INSERT INTO sm_stock_kline VALUES ('688489','三未测试',:d,1,0,10,11,10,:cl,10,:amt,:chg)"),
                {"d": ds, "cl": 10.0 * (1 + chg_a / 100.0), "amt": 4.0e11, "chg": chg_a},
            )
            # 000938
            c.execute(
                text("INSERT INTO sm_stock_kline VALUES ('000938','紫光测试',:d,1,0,20,20.5,19.8,20.4,20,:amt,2.0)"),
                {"d": ds, "amt": 5.0e11},
            )
            # 600100: ZT for last 4 sessions
            chg_s = 10.0 if i >= len(trading_days) - 4 else 0.2
            c.execute(
                text("INSERT INTO sm_stock_kline VALUES ('600100','连板测试',:d,1,0,10,:hi,10,:cl,10,:amt,:chg)"),
                {"d": ds, "hi": 10.0 * (1 + chg_s / 100.0), "cl": 10.0 * (1 + chg_s / 100.0), "amt": 2.5e11, "chg": chg_s},
            )
            # 002001: broken ZT + intraday fade + crash on last day
            if is_last:
                c.execute(
                    text("INSERT INTO sm_stock_kline VALUES ('002001','炸板测试',:d,1,0,10.5,11.0,9.1,9.2,10.0,1.6e11,-8.0)"),
                    {"d": ds},
                )
            else:
                c.execute(
                    text("INSERT INTO sm_stock_kline VALUES ('002001','炸板测试',:d,1,0,10,10.1,9.9,10.0,10.0,1.5e11,0.0)"),
                    {"d": ds},
                )

        # Future day 2027-01-04 extreme crash/spike (MUST be excluded when requested_date='2026-12-31'!)
        c.execute(
            text("INSERT INTO sm_stock_kline VALUES ('000938','紫光测试','2027-01-04',1,0,20,24,20,24,20,9e12,20.0)")
        )

        # Broad ETFs: insert BOTH adjust_type=0 AND adjust_type=1 to verify no double-counting
        for i, d in enumerate(trading_days[-21:]):
            ds = d.isoformat()
            amt_300 = 2.0e10 if i == 20 else 1.0e10  # 2.0x volume surge on last day
            for adj in (0, 1):
                c.execute(
                    text("INSERT INTO sm_etf_kline VALUES ('510300',:d,1,:adj,4.067,0.87,:amt)"),
                    {"d": ds, "adj": adj, "amt": amt_300},
                )

        # Capital flow daily
        c.execute(text("INSERT INTO sm_stock_capital_flow_daily VALUES ('000938','2026-12-31',2.5e10,-7.0e9)"))

        # LHB seats: 机构专用 (+1.2亿) vs 营业部 (-0.5亿) + overlapping smaller reason on same stock
        c.execute(text("INSERT INTO st_a_list_info VALUES ('2026-12-31','000938','机构专用','日涨幅偏离7%',1.5e8,0.3e8,1.2e8)"))
        c.execute(text("INSERT INTO st_a_list_info VALUES ('2026-12-31','000938','东方财富拉萨营业部','日涨幅偏离7%',0.2e8,0.7e8,-0.5e8)"))
        c.execute(text("INSERT INTO st_a_list_info VALUES ('2026-12-31','000938','机构专用','三日涨幅偏离',0.6e8,0.1e8,0.5e8)"))
        # Future LHB row must NOT leak
        c.execute(text("INSERT INTO st_a_list_info VALUES ('2027-01-04','000938','机构专用','日涨幅偏离7%',9e8,0,9e8)"))

        # Notices (with association_validated=1)
        c.execute(text("INSERT INTO si_notice_eastmoney VALUES ('000938','2026-12-30','关于大股东减持计划公告',1)"))
        c.execute(text("INSERT INTO si_notice_eastmoney VALUES ('688489','2026-12-31','关于股票交易严重异常波动公告',1)"))
    return eng


def test_full_five_dim_context_and_ui_rendering():
    eng = _create_sqlite_fixture()

    # Batch anomaly helper causality test
    with eng.connect() as conn:
        amap = batch_regulatory_anomaly_map(conn, ["688489", "000938"], "2026-12-31")
    assert amap["688489"]["level"] == "TRIGGERED"
    assert amap["000938"]["level"] == "SAFE"

    # Mock popularity_board so unit test focuses deterministically on 5-dim engine
    fake_pb = {
        "styles": [
            {"id": "first_board", "name": "首板强攻", "short": "首板", "color": "#dc2626", "avg_next_pct": 0.64, "avg_next_5d_pct": 1.15, "momentum_delta_pct": 0.51, "avg_win_rate": 52.7},
            {"id": "rebound", "name": "分歧反包", "short": "反包", "color": "#0284c7", "avg_next_pct": -0.05, "avg_next_5d_pct": -0.60, "momentum_delta_pct": -0.55, "avg_win_rate": 46.1},
        ]
    }
    with patch("server.engine.popularity_board.build_popularity_board", return_value=fake_pb):
        ctx = build_market_behavior_context(eng, requested_date="2026-12-31", force=True)

    assert ctx["status"] == "ok"
    assert ctx["trade_date"] == "2026-12-31"
    # P1: Funding calendar detected New Year Eve & next session 2027-01-04
    assert ctx["funding_calendar"]["next_trade_date"] == "2027-01-04"
    assert any(w["tag"] == "pre_new_year_t1" for w in ctx["funding_calendar"]["active_windows"])
    # Honest missing lifting table (never fake 0)
    assert ctx["funding_calendar"]["lifting"]["available"] is False
    assert "暂未采集" in ctx["funding_calendar"]["lifting"]["status_label"]

    # P1: Capacity tier (1.31T = 13,100亿 -> 1.0T_1.5T)
    assert ctx["market_capacity"]["tier_key"] == "1.0T_1.5T"
    assert ctx["market_capacity"]["amount_wan_yi"] == pytest.approx(1.31, abs=0.05)

    # P3: Capital game hard evidence (no future 2027-01-04 leak, no ETF adjust_type double-count)
    lhb = ctx["capital_game"]["lhb_seats"]
    assert lhb["inst_today_net_yi"] == pytest.approx(1.2, abs=0.01)
    assert lhb["non_inst_today_net_yi"] == pytest.approx(-0.5, abs=0.01)
    etf300 = next(e for e in ctx["capital_game"]["broad_etfs"]["items"] if e["code"] == "510300")
    assert etf300["available"] is True
    assert etf300["vol_ratio_20d"] == pytest.approx(2.0, abs=0.05)
    assert "放量收红" in etf300["signal"]
    # Honest empty margin table
    assert ctx["capital_game"]["margin_feed"]["available"] is False
    assert "暂未采集" in ctx["capital_game"]["margin_feed"]["status_label"]
    # Notices
    assert ctx["capital_game"]["notice_pressure"]["reduction_stocks"] == 1
    assert ctx["capital_game"]["notice_pressure"]["regulatory_stocks"] == 1

    # P2: Regulatory env & severe anomaly list
    reg = ctx["regulatory_env"]
    assert reg["max_streak"] == 4
    assert reg["triggered_count"] == 1
    assert reg["anomaly_stocks"][0]["code"] == "688489"
    assert reg["broken_zt_count"] == 1

    # P2: Profit migration + 5 questions + falsification conditions
    mig = ctx["profit_migration"]
    assert mig["style_rows"][0]["trend"] == "升温↗"
    assert mig["style_rows"][1]["trend"] == "退温↘"
    assert len(ctx["five_questions"]) == 5
    assert len(ctx["falsification_conditions"]) >= 3

    # Node.js UI syntax & render smoke test
    js_files = [
        REPO_ROOT / "server/static/js/market-behavior-panel.js",
        REPO_ROOT / "server/static/js/solo-cockpit.js",
        REPO_ROOT / "server/static/js/follow-market-panel.js",
        REPO_ROOT / "server/static/js/popularity-board.js",
    ]
    for jf in js_files:
        chk = subprocess.run(["node", "--check", str(jf)], capture_output=True, text=True, check=False)
        assert chk.returncode == 0, f"node --check failed on {jf.name}: {chk.stderr}"

    panel_js = str(REPO_ROOT / "server/static/js/market-behavior-panel.js").replace("\\", "/")
    render_script = (
        f"const p = require('{panel_js}');"
        "const data = JSON.parse(require('fs').readFileSync(0,'utf8'));"
        "const html = p.renderHtml(data);"
        "process.stdout.write(html);"
    )
    proc = subprocess.run(
        ["node", "-e", render_script],
        input=json.dumps(ctx, ensure_ascii=False),
        capture_output=True,
        text=True,
        encoding="utf-8",
        check=True,
    )
    html = proc.stdout
    assert "资金行为与市场推演（五维驾驶舱）" in html
    assert "次日证伪条件" in html
    assert "三未测试" in html
    assert "暂未采集" in html
    assert "undefined" not in html
    assert "NaN" not in html
