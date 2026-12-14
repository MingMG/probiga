# -*- coding: utf-8 -*-
"""Deterministic tests for dual-track tactical daily review and its callers."""
from __future__ import annotations

import json
from datetime import date, timedelta
from pathlib import Path
from unittest.mock import patch

import pytest
from sqlalchemy import create_engine, text

from biz.review.tactical_review import (
    COMPLIANCE_NOTE,
    SCHEMA_VERSION,
    build_tactical_review,
    render_tactical_review_markdown,
)
from server.api.routers import hot_data


def _create_sqlite_fixture():
    eng = create_engine("sqlite:///:memory:")
    with eng.begin() as conn:
        conn.execute(text("""
            CREATE TABLE si_trade_calendar (trade_date TEXT, trade_status INT)
        """))
        conn.execute(text("""
            CREATE TABLE sm_stock_snapshot (
                stock_code TEXT, short_name TEXT, trade_date TEXT,
                open REAL, high REAL, low REAL, close REAL, pre_close REAL,
                change_pct REAL, change_3d REAL, change_5d REAL, change_10d REAL,
                volume REAL, amount REAL, turnover_ratio REAL,
                main_net_inflow REAL, max_net_inflow REAL, lg_net_inflow REAL,
                industry TEXT
            )
        """))
        conn.execute(text("""
            CREATE TABLE sm_stock_kline (
                stock_code TEXT, trade_date TEXT, k_type INT, adjust_type INT,
                open REAL, high REAL, low REAL, close REAL, volume REAL
            )
        """))
        conn.execute(text("""
            CREATE TABLE sm_stock_capital_flow_daily (
                stock_code TEXT, trade_date TEXT,
                main_net_inflow REAL, max_net_inflow REAL, lg_net_inflow REAL
            )
        """))
        conn.execute(text("""
            CREATE TABLE si_stock_finance (
                stock_code TEXT, report_date TEXT, report_type TEXT, notice_date TEXT,
                total_rev REAL, total_rev_yoy_gr REAL, net_profit_attr_sh REAL,
                net_profit_yoy_gr REAL, non_gaap_net_profit REAL,
                gross_margin REAL, net_margin REAL, asset_liab_ratio REAL, oper_cf_ps REAL
            )
        """))
        conn.execute(text("""
            CREATE TABLE st_user_portfolio (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                stock_code TEXT, short_name TEXT, cost_price REAL, shares INT,
                position_source TEXT, position_date TEXT, sort_order INT,
                notes TEXT, is_holding INT
            )
        """))
        conn.execute(text("""
            CREATE TABLE st_news_flash (source TEXT, title TEXT, publish_time TEXT)
        """))
        conn.execute(text("""
            CREATE TABLE si_notice_eastmoney (
                stock_code TEXT, title TEXT, column_name TEXT, notice_date TEXT, source_time TEXT
            )
        """))

        # Calendar: prior day 2026-12-11, review day 2026-12-14, future day 2026-12-15
        conn.execute(text(
            "INSERT INTO si_trade_calendar VALUES ('2026-12-11', 1), ('2026-12-14', 1), ('2026-12-15', 1)"
        ))

        # Prior day total amount: 1.72万亿 (shrinking today by ~2200亿)
        conn.execute(text("""
            INSERT INTO sm_stock_snapshot VALUES
            ('000001','样本昨量','2026-12-11',10,10,10,10,10,0,0,0,0,1,1720000000000,1,0,0,0,'银行')
        """))

        # Review day 2026-12-14 snapshots covering:
        # 1) Holdings: 300115 长盈精密 (洗盘+盘后催化), 605577 龙版传媒 (T+1新买多头), 300133 华策影视 (空头弱势)
        # 2) Pre-empted industry: 乘用车 (消费税盘后官宣但盘中已抢爆且回落极小)
        # 3) True repair industry: 消费电子 (盘中冲高回落洗盘 + 盘后苹果催化)
        # 4) Steady main-wave picks: 600089 特变电工, 300124 汇川技术
        # 5) Hugging-group active cores + Pullback + Meltdown anchors
        snap_rows = [
            # Holdings
            ("300115", "长盈精密", "2026-12-14", 27.80, 28.24, 26.44, 26.80, 26.55, 0.94, -0.2, -0.3, -3.9, 566657, 15.38e8, 4.17, 0.24e8, 0.18e8, 0.06e8, "消费电子"),
            ("605577", "龙版传媒", "2026-12-14", 18.88, 19.93, 17.58, 19.63, 18.80, 4.41, 6.2, 9.8, 12.0, 472000, 8.92e8, 10.63, 0.20e8, 0.32e8, -0.12e8, "出版"),
            ("300133", "华策影视", "2026-12-14", 7.95, 8.18, 7.67, 7.79, 7.84, -0.64, 1.1, 0.1, -6.5, 915000, 7.22e8, 5.50, -0.17e8, 0.01e8, -0.18e8, "影视院线"),
            # Extra 消费电子 members for true-repair sector detection (median fade >= 2.2%, post-close news)
            ("002475", "立讯精密", "2026-12-14", 45.50, 46.80, 44.90, 45.42, 44.75, 1.50, -1.0, -3.8, -4.0, 700000, 32.4e8, 1.0, 2.81e8, 2.85e8, -0.04e8, "消费电子"),
            ("002600", "领益智造", "2026-12-14", 11.47, 11.48, 10.90, 10.97, 10.85, 1.11, 1.5, 2.1, 1.0, 750000, 8.2e8, 1.0, -1.19e8, -1.09e8, -0.10e8, "消费电子"),
            ("300433", "蓝思科技", "2026-12-14", 23.21, 23.66, 22.85, 23.02, 22.92, 0.44, -0.5, -3.8, -2.0, 420000, 9.8e8, 0.8, -0.50e8, -0.14e8, -0.36e8, "消费电子"),
            # Pre-empted sector: 乘用车 (median chg >= 1.5%, median fade <= 1.8%, flow >= 5e8, post-close 消费税 news)
            ("601633", "长城汽车", "2026-12-14", 12.40, 12.78, 12.30, 12.78, 11.62, 9.98, 6.0, 5.5, 4.0, 580000, 7.3e8, 0.9, 3.95e8, 2.80e8, 1.15e8, "乘用车"),
            ("002594", "比亚迪", "2026-12-14", 73.54, 78.20, 73.54, 77.15, 73.36, 5.17, 4.2, 5.8, 3.0, 770000, 59.3e8, 2.2, 10.10e8, 11.29e8, -1.19e8, "乘用车"),
            ("000572", "海马汽车", "2026-12-14", 2.82, 3.10, 2.81, 3.10, 2.82, 9.93, 9.9, 9.9, 8.0, 1250000, 3.8e8, 7.6, 1.78e8, 1.10e8, 0.68e8, "乘用车"),
            ("000625", "长安汽车", "2026-12-14", 6.60, 6.82, 6.58, 6.76, 6.58, 2.74, 3.0, 5.5, 4.0, 950000, 6.4e8, 1.1, 0.26e8, 0.27e8, -0.01e8, "乘用车"),
            # Steady main-wave picks in 电网设备 / 自动化设备
            ("600089", "特变电工", "2026-12-14", 18.14, 18.65, 18.10, 18.57, 18.16, 2.26, 2.5, 2.8, 4.0, 800000, 14.8e8, 1.6, 3.16e8, 2.97e8, 0.19e8, "电网设备"),
            ("000400", "许继电气", "2026-12-14", 26.89, 27.59, 26.46, 27.20, 26.82, 1.42, 2.1, 3.9, 5.0, 240000, 6.7e8, 2.4, 0.16e8, 0.27e8, -0.11e8, "电网设备"),
            ("601179", "中国西电", "2026-12-14", 10.58, 10.99, 10.41, 10.83, 10.50, 3.14, 4.0, 5.5, 6.0, 1700000, 18.5e8, 3.4, 1.26e8, 0.22e8, 1.04e8, "电网设备"),
            ("301120", "新特电气", "2026-12-14", 11.88, 13.99, 11.78, 13.99, 11.66, 19.98, 16.6, 31.2, 29.3, 390000, 5.3e8, 17.7, 2.44e8, 1.92e8, 0.52e8, "电网设备"),
            ("300124", "汇川技术", "2026-12-14", 55.48, 57.88, 55.48, 57.10, 55.10, 3.63, 3.8, 4.6, 5.5, 390000, 22.6e8, 1.6, 4.30e8, 4.88e8, -0.58e8, "自动化设备"),
            # Hugging-group active cores (>= 4 needed for shrinking hugging-group regime)
            ("000158", "常山北明", "2026-12-14", 24.13, 25.41, 22.70, 25.18, 23.82, 5.71, 3.0, 0.7, 36.3, 4200000, 103.8e8, 26.8, 1.06e8, 1.0e8, 0.06e8, "计算机"),
            ("002268", "电科网安", "2026-12-14", 24.96, 25.88, 24.46, 25.73, 24.58, 4.68, 12.0, 25.8, 93.0, 1400000, 35.6e8, 16.7, 2.71e8, 2.0e8, 0.71e8, "计算机"),
            ("002086", "东方海洋", "2026-12-14", 6.24, 6.58, 6.09, 6.58, 5.98, 10.03, 10.0, 12.7, 54.8, 6400000, 41.6e8, 41.0, 9.05e8, 7.0e8, 2.05e8, "医药生物"),
            ("603667", "五洲新春", "2026-12-14", 60.01, 61.04, 58.26, 61.04, 55.49, 10.00, 16.0, 19.2, 13.3, 470000, 28.9e8, 12.5, 16.79e8, 13.11e8, 3.68e8, "通用设备"),
            # Pullback weak-to-strong candidate
            ("000555", "神州信息", "2026-12-14", 14.81, 15.44, 13.38, 15.00, 14.52, 3.31, -1.4, 11.8, 62.3, 1800000, 27.4e8, 19.4, -0.85e8, -0.2e8, -0.65e8, "计算机"),
            # Meltdown anchors (>= 3)
            ("600839", "四川长虹", "2026-12-14", 7.80, 7.85, 7.10, 7.19, 7.88, -8.76, -15.0, -23.4, 3.9, 6800000, 50.5e8, 15.0, -5.84e8, -4.0e8, -1.84e8, "家用电器"),
            ("002197", "证通电子", "2026-12-14", 10.50, 10.55, 9.59, 9.59, 10.65, -9.95, -10.0, -15.6, 2.1, 2000000, 19.9e8, 36.8, -2.80e8, -2.0e8, -0.80e8, "计算机"),
            ("002642", "荣联科技", "2026-12-14", 15.10, 15.11, 12.80, 13.82, 14.22, -2.81, -1.4, 12.4, 32.8, 2600000, 37.3e8, 42.0, -12.25e8, -11.68e8, -0.57e8, "计算机"),
            # Bulk market filler to set total amount ~1.50万亿 (shrink ~2200亿 vs 1.72万亿)
            ("601398", "工商银行", "2026-12-14", 6.00, 6.05, 5.98, 6.02, 6.00, 0.33, 0.5, 0.6, 0.8, 1000000, 14500e8, 0.5, 0.5e8, 0.4e8, 0.1e8, "银行"),
        ]
        for row in snap_rows:
            conn.execute(text("""
                INSERT INTO sm_stock_snapshot VALUES (
                    :c,:n,:d,:o,:h,:l,:cl,:pc,:chg,:c3,:c5,:c10,:v,:a,:tr,:mf,:sf,:lf,:ind
                )
            """), dict(zip(
                ["c","n","d","o","h","l","cl","pc","chg","c3","c5","c10","v","a","tr","mf","sf","lf","ind"],
                row,
            )))

        # Portfolio holdings
        conn.execute(text("""
            INSERT INTO st_user_portfolio (stock_code, short_name, cost_price, shares, position_source, position_date, sort_order, notes, is_holding)
            VALUES
            ('300115', '长盈精密', 28.494, 3500, 'manual', '2026-12-01', 1, '', 1),
            ('605577', '龙版传媒', 19.900, 2400, 'today_buy', '2026-12-14', 2, '', 1),
            ('300133', '华策影视', 9.6607, 9400, 'manual', '2026-11-25', 3, '', 1)
        """))

        # Generate 65 daily klines up to 2026-12-14 PLUS one future bar on 2026-12-15 (PIT leakage trap!)
        base_dt = date(2026, 12, 14)
        kline_specs = {
            "300115": (26.80, 0.0),    # coiled around 26.8
            "605577": (19.63, 0.06),   # ascending bull trend
            "300133": (7.79, -0.025),  # descending bear trend (MAs above price)
            "600089": (18.57, 0.01),   # coiled bull near 60d high
            "000400": (27.20, 0.03),   # ascending near 60d high
            "601179": (10.83, 0.005),
            "300124": (57.10, 0.05),
            "000158": (25.18, 0.08),
            "002268": (25.73, 0.15),
        }
        for code, (end_c, slope) in kline_specs.items():
            for i in range(65):
                dt = (base_dt - timedelta(days=i)).isoformat()
                c = round(max(1.0, end_c - slope * i), 2)
                conn.execute(text(
                    "INSERT INTO sm_stock_kline VALUES (:c,:d,1,0,:o,:h,:l,:cl,100000)"
                ), {"c": code, "d": dt, "o": c, "h": round(c * 1.01, 2), "l": round(c * 0.99, 2), "cl": c})
            # Future bar that MUST NEVER leak into 2026-12-14 metrics
            conn.execute(text(
                "INSERT INTO sm_stock_kline VALUES (:c,'2026-12-15',1,0,999,999,999,999,9999999)"
            ), {"c": code})

        # Capital flows (5 days + future leak trap on 2026-12-15)
        flow_data = {
            "300115": [("2026-12-14", 0.24e8), ("2026-12-11", -0.11e8), ("2026-12-10", -0.32e8), ("2026-12-09", -0.13e8), ("2026-12-08", 0.95e8), ("2026-11-30", 11.0e8)],
            "605577": [("2026-12-14", 0.20e8), ("2026-12-11", -0.18e8), ("2026-12-10", 1.54e8), ("2026-12-09", -0.20e8), ("2026-12-08", -0.13e8)],
            "300133": [("2026-12-14", -0.17e8), ("2026-12-11", 0.40e8), ("2026-12-10", 0.08e8), ("2026-12-09", 0.20e8), ("2026-12-08", 0.46e8)],
            "600089": [("2026-12-14", 3.16e8), ("2026-12-11", 0.17e8), ("2026-12-10", 0.55e8)],
            "000400": [("2026-12-14", 0.16e8), ("2026-12-11", 0.68e8), ("2026-12-10", 0.15e8)],
            "601179": [("2026-12-14", 1.26e8), ("2026-12-11", 0.75e8), ("2026-12-10", 1.14e8)],
            "300124": [("2026-12-14", 4.30e8), ("2026-12-11", 1.52e8), ("2026-12-10", -1.31e8)],
        }
        for code, items in flow_data.items():
            for dt, val in items:
                conn.execute(text(
                    "INSERT INTO sm_stock_capital_flow_daily VALUES (:c,:d,:m,:s,0)"
                ), {"c": code, "d": dt, "m": val, "s": val * 0.8})
            conn.execute(text(
                "INSERT INTO sm_stock_capital_flow_daily VALUES (:c,'2026-12-15',99900000000,99900000000,0)"
            ), {"c": code})

        # PIT finance rows + future notice trap
        fin_rows = [
            ("300115", "2026-09-30", "三季报", "2026-10-29", 164.5e8, 21.8, -0.66e8, -114.2, -0.82e8, 16.1, -0.3, 67.6, 0.36),
            ("605577", "2026-09-30", "三季报", "2026-10-28", 13.3e8, 3.8, 2.65e8, -9.8, 2.32e8, 44.6, 19.9, 32.7, 0.43),
            ("605577", "2026-06-30", "中报", "2026-08-25", 6.6e8, 5.6, 0.79e8, -34.5, 0.68e8, 43.8, 11.9, 32.7, 0.05),
            ("300133", "2026-09-30", "三季报", "2026-10-29", 12.1e8, 16.5, 1.77e8, 0.9, 1.19e8, 34.3, 16.2, 44.6, -0.49),
            ("300133", "2026-06-30", "中报", "2026-08-26", 6.8e8, -13.2, 1.67e8, 42.0, 0.84e8, 40.8, 24.9, 42.7, -0.11),
            ("600089", "2026-09-30", "三季报", "2026-10-29", 720e8, 17.0, 35.4e8, -35.0, 32.0e8, 22.0, 5.0, 57.0, 0.90),
            ("300124", "2026-09-30", "三季报", "2026-10-29", 310e8, 20.0, 44.0e8, 3.0, 42.0e8, 31.0, 14.0, 48.0, 1.50),
            ("601179", "2026-09-30", "三季报", "2026-10-29", 180e8, 11.0, 11.5e8, 23.0, 10.8e8, 20.0, 6.4, 43.0, 0.55),
            # Future notice_date that MUST be filtered out on 2026-12-14
            ("300115", "2026-12-31", "年报", "2026-12-15", 999e8, 999.0, 999e8, 999.0, 999e8, 99.0, 99.0, 1.0, 99.0),
        ]
        for fr in fin_rows:
            conn.execute(text(
                "INSERT INTO si_stock_finance VALUES "
                "(:c,:rd,:rt,:nd,:rev,:ry,:np,:ny,:ng,:gm,:nm,:dr,:ocf)"
            ), dict(zip(
                ["c", "rd", "rt", "nd", "rev", "ry", "np", "ny", "ng", "gm", "nm", "dr", "ocf"],
                fr,
            )))

        # Post-close news: 消费税 (16:00, pre-empted in 乘用车), 苹果目标价 (19:55, true repair in 消费电子), 快手下架短剧 (16:42, negative for 影视院线)
        conn.execute(text("""
            INSERT INTO st_news_flash VALUES
            ('eastmoney', '财政部：消费税征收环节后移 二手车乘用车免征', '2026-12-14 16:00:00'),
            ('eastmoney', '花旗将苹果目标价从365美元上调至400美元', '2026-12-14 19:55:00'),
            ('eastmoney', '快手：累计前置拦截、整改、下架违规微短剧2.8万余部', '2026-12-14 16:42:00')
        """))
        conn.execute(text("""
            INSERT INTO si_notice_eastmoney VALUES
            ('300115', '长盈精密：董事会同意核销全资子公司596.4万元坏账', '临时公告', '2026-12-14', '2026-12-14 17:01:00')
        """))
    return eng


def test_build_tactical_review_dual_track_pit_and_preempted_detection(monkeypatch):
    monkeypatch.setenv("PROBIGA_ACCOUNT_CASH", "47200")
    eng = _create_sqlite_fixture()
    res = build_tactical_review(eng, "2026-12-14")

    assert res["schema_version"] == SCHEMA_VERSION
    assert res["status"] == "READY"

    # 1) Market ecology adapts to shrinking hugging-group + meltdown market
    regime = res["market_regime"]
    assert "抱团" in regime["regime_label"]
    assert regime["amount_delta_yi"] < -1000
    assert len(regime["meltdown_anchors"]) >= 3
    alloc = regime["track_allocation"]
    assert alloc["steady_single_cap_pct"] > alloc["short_single_cap_pct"]

    # 2) Holdings 5D review respects PIT and detects key flags
    holdings = {item["stock_code"]: item for item in res["holdings_review"]["items"]}
    assert set(holdings.keys()) == {"300115", "605577", "300133"}
    assert res["holdings_review"]["cash_yuan"] == 47200.0

    cy = holdings["300115"]
    assert cy["kline"]["close"] == 26.80  # future 2026-12-15 bar (999) MUST NOT leak
    assert cy["flow"]["sum5_yuan"] < 1e9  # future flow (999亿) MUST NOT leak
    assert cy["finance"]["report_type"] == "三季报"  # future 年报 MUST NOT leak
    assert "归母净利亏损" in cy["finance"]["flags"]
    assert "增收不增利" in cy["finance"]["flags"]
    assert cy["flow"]["peak_day"]["date"] == "2026-11-30"
    assert len(cy["scenarios"]) == 3
    assert "万元（" in cy["position_plan"]  # amount first, shares second

    lb = holdings["605577"]
    assert lb["t1_locked"] is True
    assert any("Q3单季大反弹" in f for f in lb["finance"]["flags"])

    hc = holdings["300133"]
    assert any("Q3单季失速" in f for f in hc["finance"]["flags"])
    assert "经营现金流连负" in hc["finance"]["flags"]
    assert any("微短剧" in t for t in hc["negative_catalysts"])

    # 3) Mainline ladders distinguish pre-empted vs true repair
    ladders_by_ind = {x["industry"]: x for x in res["mainline_ladders"]}
    assert "已被抢先手" in ladders_by_ind["乘用车"]["expectation_state"]
    assert "真修复预期" in ladders_by_ind["消费电子"]["expectation_state"]

    # 4) Dual-track action board includes BOTH steady main-wave AND short-term elastic AND avoid list
    board = res["action_board"]
    steady_codes = {x["stock_code"] for x in board["steady_main_wave"]}
    short_codes = {x["stock_code"] for x in board["short_term_elastic"]}
    avoid_codes = {x["stock_code"] for x in board["avoid_list"]}
    assert {"600089", "300124"}.intersection(steady_codes)
    assert "002594" not in steady_codes  # pre-empted sector excluded from steady main-wave buys
    assert {"000158", "002268", "603667", "000555"}.intersection(short_codes)
    assert {"002594", "601633", "600839", "002642"}.intersection(avoid_codes)

    # 5) Rendered markdown carries compliance disclaimer & all 4 sections
    md = render_tactical_review_markdown(res)
    assert "双轨实战复盘" in md
    assert "实盘持仓逐股五维精拆" in md
    assert "抢先手 vs 真修复" in md
    assert "双轨明日实战决策表" in md
    assert COMPLIANCE_NOTE in md


def test_export_daily_review_appends_ready_tactical_markdown_and_keeps_legacy_unchanged():
    tactical = {"status": "READY", "markdown": "## 🎯 双轨实战复盘\n- 测试正文"}
    row_with_tactical = {
        "review_date": date(2026, 12, 14),
        "adjust_type": 0,
        "publish_status": "ready",
        "compact_review": "量化正文",
        "quality_json": "{}",
        "factor_validation_json": json.dumps({"tactical_review": tactical}, ensure_ascii=False),
    }
    with patch("server.api.routers.hot_data._read_sql", return_value=[row_with_tactical]):
        exported = hot_data.export_daily_review("2026-12-14")
    assert exported["publish_status"] == "ready"
    assert "量化正文" in exported["text"]
    assert "双轨实战复盘" in exported["text"]


def test_app_js_renders_tactical_review_card():
    js_path = Path(__file__).resolve().parents[1] / "server" / "static" / "js" / "app.js"
    src = js_path.read_text(encoding="utf-8")
    assert "factors.tactical_review" in src
    assert "review-tactical-card" in src


def test_published_review_content_appends_tactical_review_without_breaking_facts_hash():
    from biz.review import daily_reports

    tactical = {"status": "READY", "markdown": "## 🎯 双轨实战复盘\n- 双轨内容"}
    digest = {
        "review_date": "2026-12-14",
        "compact_review": "基础事实\n\n" + daily_reports.FACTS_NOTE,
        "factor_validation_json": {"tactical_review": tactical},
    }
    with patch.object(daily_reports, "render_compact_review", return_value="基础事实"):
        out = daily_reports.published_review_content(digest)
    assert out is not None
    assert "基础事实" in out
    assert "## 🎯 双轨实战复盘" in out
