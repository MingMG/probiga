# -*- coding: utf-8 -*-
"""Deterministic tests for single-source vetted tactical daily review and its callers."""
from __future__ import annotations

import json
from datetime import date, timedelta
from pathlib import Path
from unittest.mock import patch

from sqlalchemy import create_engine, text

from biz.review.tactical_review import (
    COMPLIANCE_NOTE,
    SCHEMA_VERSION,
    build_tactical_review,
    render_tactical_review_markdown,
)
from server.api.routers import hot_data


def _create_sqlite_fixture(*, include_formal_signals: bool = True):
    eng = create_engine("sqlite:///:memory:")
    with eng.begin() as conn:
        conn.execute(text("CREATE TABLE si_trade_calendar (trade_date TEXT, trade_status INT)"))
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
        conn.execute(text("CREATE TABLE st_news_flash (source TEXT, title TEXT, publish_time TEXT)"))
        conn.execute(text("""
            CREATE TABLE si_notice_eastmoney (
                stock_code TEXT, title TEXT, column_name TEXT, notice_date TEXT, source_time TEXT
            )
        """))
        conn.execute(text("""
            CREATE TABLE st_screener_candidate_pool (
                stock_code TEXT, stock_name TEXT, source TEXT, screen_name TEXT,
                score REAL, as_of_date TEXT, status TEXT, reason TEXT, payload_json TEXT
            )
        """))
        conn.execute(text("""
            CREATE TABLE st_strategy_center_signal (
                stock_code TEXT, stock_name TEXT, trade_date TEXT, strategy_key TEXT,
                signal_direction TEXT, signal_status TEXT, effective_score REAL,
                gate_status TEXT, gate_reason TEXT, entry_low REAL, entry_high REAL, stop_loss REAL
            )
        """))

        conn.execute(text(
            "INSERT INTO si_trade_calendar VALUES ('2026-12-11', 1), ('2026-12-14', 1), ('2026-12-15', 1)"
        ))
        conn.execute(text("""
            INSERT INTO sm_stock_snapshot VALUES
            ('000001','样本昨量','2026-12-11',10,10,10,10,10,0,0,0,0,1,1720000000000,1,0,0,0,'银行')
        """))

        snap_rows = [
            # Holdings
            ("300115", "长盈精密", "2026-12-14", 27.80, 28.24, 26.44, 26.80, 26.55, 0.94, -0.2, -0.3, -3.9, 566657, 15.38e8, 4.17, 0.24e8, 0.18e8, 0.06e8, "消费电子"),
            ("605577", "龙版传媒", "2026-12-14", 18.88, 19.93, 17.58, 19.63, 18.80, 4.41, 6.2, 9.8, 12.0, 472000, 8.92e8, 10.63, 0.20e8, 0.32e8, -0.12e8, "出版"),
            ("300133", "华策影视", "2026-12-14", 7.95, 8.18, 7.67, 7.79, 7.84, -0.64, 1.1, 0.1, -6.5, 915000, 7.22e8, 5.50, -0.17e8, 0.01e8, -0.18e8, "影视院线"),
            # 消费电子 (true repair)
            ("002475", "立讯精密", "2026-12-14", 45.50, 46.80, 44.90, 45.42, 44.75, 1.50, -1.0, -3.8, -4.0, 700000, 32.4e8, 1.0, 2.81e8, 2.85e8, -0.04e8, "消费电子"),
            ("002600", "领益智造", "2026-12-14", 11.47, 11.48, 10.90, 10.97, 10.85, 1.11, 1.5, 2.1, 1.0, 750000, 8.2e8, 1.0, -1.19e8, -1.09e8, -0.10e8, "消费电子"),
            ("300433", "蓝思科技", "2026-12-14", 23.21, 23.66, 22.85, 23.02, 22.92, 0.44, -0.5, -3.8, -2.0, 420000, 9.8e8, 0.8, -0.50e8, -0.14e8, -0.36e8, "消费电子"),
            # 乘用车 (pre-empted)
            ("601633", "长城汽车", "2026-12-14", 12.40, 12.78, 12.30, 12.78, 11.62, 9.98, 6.0, 5.5, 4.0, 580000, 7.3e8, 0.9, 3.95e8, 2.80e8, 1.15e8, "乘用车"),
            ("002594", "比亚迪", "2026-12-14", 73.54, 78.20, 73.54, 77.15, 73.36, 5.17, 4.2, 5.8, 3.0, 770000, 59.3e8, 2.2, 10.10e8, 11.29e8, -1.19e8, "乘用车"),
            ("000572", "海马汽车", "2026-12-14", 2.82, 3.10, 2.81, 3.10, 2.82, 9.93, 9.9, 9.9, 8.0, 1250000, 3.8e8, 7.6, 1.78e8, 1.10e8, 0.68e8, "乘用车"),
            ("000625", "长安汽车", "2026-12-14", 6.60, 6.82, 6.58, 6.76, 6.58, 2.74, 3.0, 5.5, 4.0, 950000, 6.4e8, 1.1, 0.26e8, 0.27e8, -0.01e8, "乘用车"),
            # 电网设备 / 自动化设备 (valid mainlines)
            ("600089", "特变电工", "2026-12-14", 18.14, 18.65, 18.10, 18.57, 18.16, 2.26, 2.5, 2.8, 4.0, 800000, 14.8e8, 1.6, 3.16e8, 2.97e8, 0.19e8, "电网设备"),
            ("000400", "许继电气", "2026-12-14", 26.89, 27.59, 26.46, 27.20, 26.82, 1.42, 2.1, 3.9, 5.0, 240000, 6.7e8, 2.4, 0.16e8, 0.27e8, -0.11e8, "电网设备"),
            ("601179", "中国西电", "2026-12-14", 10.58, 10.99, 10.41, 10.83, 10.50, 3.14, 4.0, 5.5, 6.0, 1700000, 18.5e8, 3.4, 1.26e8, 0.22e8, 1.04e8, "电网设备"),
            ("301120", "新特电气", "2026-12-14", 11.88, 13.99, 11.78, 13.99, 11.66, 19.98, 16.6, 31.2, 29.3, 390000, 5.3e8, 17.7, 2.44e8, 1.92e8, 0.52e8, "电网设备"),
            ("300124", "汇川技术", "2026-12-14", 55.48, 57.88, 55.48, 57.10, 55.10, 3.63, 3.8, 4.6, 5.5, 390000, 22.6e8, 1.6, 4.30e8, 4.88e8, -0.58e8, "自动化设备"),
            # Hugging-group active cores (002268 in formal pool; 000158 & 603667 non-strategy scouting!)
            ("000158", "常山北明", "2026-12-14", 24.13, 25.41, 22.70, 25.18, 23.82, 5.71, 3.0, 0.7, 36.3, 4200000, 103.8e8, 26.8, 1.06e8, 1.0e8, 0.06e8, "计算机"),
            ("002268", "电科网安", "2026-12-14", 24.96, 25.88, 24.46, 25.73, 24.58, 4.68, 12.0, 25.8, 93.0, 1400000, 35.6e8, 16.7, 2.71e8, 2.0e8, 0.71e8, "计算机"),
            ("002086", "东方海洋", "2026-12-14", 6.24, 6.58, 6.09, 6.58, 5.98, 10.03, 10.0, 12.7, 54.8, 6400000, 41.6e8, 41.0, 9.05e8, 7.0e8, 2.05e8, "医药生物"),
            ("603667", "五洲新春", "2026-12-14", 60.01, 61.04, 58.26, 61.04, 55.49, 10.00, 16.0, 19.2, 13.3, 470000, 28.9e8, 12.5, 16.79e8, 13.11e8, 3.68e8, "通用设备"),
            # Meltdown anchors
            ("600839", "四川长虹", "2026-12-14", 7.80, 7.85, 7.10, 7.19, 7.88, -8.76, -15.0, -23.4, 3.9, 6800000, 50.5e8, 15.0, -5.84e8, -4.0e8, -1.84e8, "家用电器"),
            ("002197", "证通电子", "2026-12-14", 10.50, 10.55, 9.59, 9.59, 10.65, -9.95, -10.0, -15.6, 2.1, 2000000, 19.9e8, 36.8, -2.80e8, -2.0e8, -0.80e8, "计算机"),
            ("002642", "荣联科技", "2026-12-14", 15.10, 15.11, 12.80, 13.82, 14.22, -2.81, -1.4, 12.4, 32.8, 2600000, 37.3e8, 42.0, -12.25e8, -11.68e8, -0.57e8, "计算机"),
            ("601398", "工商银行", "2026-12-14", 6.00, 6.05, 5.98, 6.02, 6.00, 0.33, 0.5, 0.6, 0.8, 1000000, 14500e8, 0.5, 0.5e8, 0.4e8, 0.1e8, "银行"),
        ]
        for row in snap_rows:
            conn.execute(text("""
                INSERT INTO sm_stock_snapshot VALUES (
                    :c,:n,:d,:o,:h,:l,:cl,:pc,:chg,:c3,:c5,:c10,:v,:a,:tr,:mf,:sf,:lf,:ind
                )
            """), dict(zip(
                ["c", "n", "d", "o", "h", "l", "cl", "pc", "chg", "c3", "c5", "c10", "v", "a", "tr", "mf", "sf", "lf", "ind"],
                row,
            )))

        conn.execute(text("""
            INSERT INTO st_user_portfolio (stock_code, short_name, cost_price, shares, position_source, position_date, sort_order, notes, is_holding)
            VALUES
            ('300115', '长盈精密', 28.494, 3500, 'manual', '2026-12-01', 1, '', 1),
            ('605577', '龙版传媒', 19.900, 2400, 'today_buy', '2026-12-14', 2, '', 1),
            ('300133', '华策影视', 9.6607, 9400, 'manual', '2026-11-25', 3, '', 1)
        """))

        if include_formal_signals:
            # Formal daily pool mechanically picks 比亚迪 (pre-empted!), 汇川技术, 中国西电, 电科网安
            conn.execute(text("""
                INSERT INTO st_screener_candidate_pool VALUES
                ('002594', '比亚迪', 'daily_pool', 'close_strength_liquidity', 0.82, '2026-12-14', 'PUBLISHED', '涨幅5.17%', '{}'),
                ('002268', '电科网安', 'daily_pool', 'close_strength_liquidity', 0.79, '2026-12-14', 'PUBLISHED', '涨幅4.68%', '{}'),
                ('300124', '汇川技术', 'daily_pool', 'close_strength_liquidity', 0.69, '2026-12-14', 'PUBLISHED', '涨幅3.63%', '{}'),
                ('601179', '中国西电', 'daily_pool', 'close_strength_liquidity', 0.65, '2026-12-14', 'PUBLISHED', '涨幅3.14%', '{}'),
                ('600839', '四川长虹', 'daily_pool', 'close_strength_liquidity', 0.50, '2026-12-14', 'PUBLISHED', '测试核按钮否决', '{}'),
                ('600089', '特变电工', 'daily_pool', 'close_strength_liquidity', 0.99, '2026-12-15', 'PUBLISHED', '未来日禁止泄漏', '{}')
            """))

        base_dt = date(2026, 12, 14)
        kline_specs = {
            "300115": (26.80, 0.0),
            "605577": (19.63, 0.06),
            "300133": (7.79, -0.025),
            "601179": (10.83, 0.02),
            "300124": (57.10, 0.05),
            "002268": (25.73, 0.15),
        }
        for code, (end_c, slope) in kline_specs.items():
            for i in range(65):
                dt = (base_dt - timedelta(days=i)).isoformat()
                c = round(max(1.0, end_c - slope * i), 2)
                conn.execute(text(
                    "INSERT INTO sm_stock_kline VALUES (:c,:d,1,0,:o,:h,:l,:cl,100000)"
                ), {"c": code, "d": dt, "o": c, "h": round(c * 1.01, 2), "l": round(c * 0.99, 2), "cl": c})
            conn.execute(text(
                "INSERT INTO sm_stock_kline VALUES (:c,'2026-12-15',1,0,999,999,999,999,9999999)"
            ), {"c": code})

        flow_data = {
            "300115": [("2026-12-14", 0.24e8), ("2026-12-11", -0.11e8), ("2026-12-10", -0.32e8), ("2026-12-09", -0.13e8), ("2026-12-08", 0.95e8), ("2026-11-30", 11.0e8)],
            "605577": [("2026-12-14", 0.20e8), ("2026-12-11", -0.18e8), ("2026-12-10", 1.54e8), ("2026-12-09", -0.20e8), ("2026-12-08", -0.13e8)],
            "300133": [("2026-12-14", -0.17e8), ("2026-12-11", 0.40e8), ("2026-12-10", 0.08e8), ("2026-12-09", 0.20e8), ("2026-12-08", 0.46e8)],
            "601179": [("2026-12-14", 1.26e8), ("2026-12-11", 0.75e8), ("2026-12-10", 1.14e8)],
            "300124": [("2026-12-14", 4.30e8), ("2026-12-11", 1.52e8), ("2026-12-10", -1.31e8)],
            "002268": [("2026-12-14", 2.71e8), ("2026-12-11", 1.10e8)],
        }
        for code, items in flow_data.items():
            for dt, val in items:
                conn.execute(text(
                    "INSERT INTO sm_stock_capital_flow_daily VALUES (:c,:d,:m,:s,0)"
                ), {"c": code, "d": dt, "m": val, "s": val * 0.8})
            conn.execute(text(
                "INSERT INTO sm_stock_capital_flow_daily VALUES (:c,'2026-12-15',99900000000,99900000000,0)"
            ), {"c": code})

        fin_rows = [
            ("300115", "2026-09-30", "三季报", "2026-10-29", 164.5e8, 21.8, -0.66e8, -114.2, -0.82e8, 16.1, -0.3, 67.6, 0.36),
            ("605577", "2026-09-30", "三季报", "2026-10-28", 13.3e8, 3.8, 2.65e8, -9.8, 2.32e8, 44.6, 19.9, 32.7, 0.43),
            ("605577", "2026-06-30", "中报", "2026-08-25", 6.6e8, 5.6, 0.79e8, -34.5, 0.68e8, 43.8, 11.9, 32.7, 0.05),
            ("300133", "2026-09-30", "三季报", "2026-10-29", 12.1e8, 16.5, 1.77e8, 0.9, 1.19e8, 34.3, 16.2, 44.6, -0.49),
            ("300133", "2026-06-30", "中报", "2026-08-26", 6.8e8, -13.2, 1.67e8, 42.0, 0.84e8, 40.8, 24.9, 42.7, -0.11),
            ("300124", "2026-09-30", "三季报", "2026-10-29", 310e8, 20.0, 44.0e8, 3.0, 42.0e8, 31.0, 14.0, 48.0, 1.50),
            ("601179", "2026-09-30", "三季报", "2026-10-29", 180e8, 11.0, 11.5e8, 23.0, 10.8e8, 20.0, 6.4, 43.0, 0.55),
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


def test_single_source_strategy_vetting_hard_slot_cap_and_scouting_isolation(monkeypatch):
    # With 4.72万 cash and 21.41万 holdings (~81.9% invested), hard slot cap MUST be 1!
    monkeypatch.setenv("PROBIGA_ACCOUNT_CASH", "47200")
    eng = _create_sqlite_fixture(include_formal_signals=True)
    res = build_tactical_review(eng, "2026-12-14")

    assert res["schema_version"] == SCHEMA_VERSION
    assert res["status"] == "READY"

    # 1) Strategy switches & shrinking hugging-group regime
    regime = res["market_regime"]
    assert "抱团" in regime["regime_label"]
    assert "steady_trend" in regime["strategy_switches"]

    # 2) PIT holdings 5D review
    holdings = {item["stock_code"]: item for item in res["holdings_review"]["items"]}
    assert holdings["300115"]["kline"]["close"] == 26.80
    assert holdings["300115"]["finance"]["report_type"] == "三季报"
    assert holdings["605577"]["t1_locked"] is True
    assert "经营现金流连负" in holdings["300133"]["finance"]["flags"]

    # 3) Formal strategy vetting: pre-empted 比亚迪 & meltdown 四川长虹 MUST be VETOED; future 600089 MUST NOT leak
    vet = res["strategy_vetting"]
    assert vet["slot_budget"]["max_new_slots"] == 1
    approved_codes = {x["stock_code"] for x in vet["approved_executable"]}
    overflow_codes = {x["stock_code"] for x in vet["watch_only_overflow"]}
    vetoed_codes = {x["stock_code"] for x in vet["vetoed_by_review"]}
    assert len(vet["approved_executable"]) == 1
    assert "600089" not in (approved_codes | overflow_codes | vetoed_codes)  # future 12-15 signal filtered!
    assert "002594" in vetoed_codes  # pre-empted 乘用车 auto-vetoed!
    assert "600839" in vetoed_codes  # meltdown anchor auto-vetoed!
    assert approved_codes.issubset({"300124", "601179", "002268"})
    assert len(overflow_codes) >= 1  # remaining qualified formal picks placed in watch-only overflow!

    # 4) Non-strategy hot names (常山北明/五洲新春/特变电工) strictly quarantined in watch-only scouting
    scouting = res["ecology_scouting"]
    scout_hug_codes = {x["stock_code"] for x in scouting["hugging_leaders"]}
    assert {"000158", "603667"}.intersection(scout_hug_codes)
    assert not scout_hug_codes.intersection(approved_codes)

    # 5) Markdown shows all 5 layers and strict 0-authority notice on scouting
    md = render_tactical_review_markdown(res)
    assert "正式策略信号复盘审查与账户硬卡名额" in md
    assert "🚫 否决" in md
    assert "非策略盘面生态侦察与回测拦截观察区（⚠️ 仅看不买 · 0 正式开仓授权）" in md
    assert COMPLIANCE_NOTE in md


def test_low_chase_coil_tier1_backtest_watch_quarantine_and_saved_cash_file(tmp_path, monkeypatch):
    from server.common.account_cash import write_account_cash

    monkeypatch.delenv("PROBIGA_ACCOUNT_CASH", raising=False)
    cash_file = tmp_path / "cash.json"
    monkeypatch.setenv("PROBIGA_ACCOUNT_CASH_PATH", str(cash_file))
    write_account_cash(47200.0)

    eng = _create_sqlite_fixture(include_formal_signals=False)
    with eng.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO st_screener_candidate_pool VALUES "
                "('300124', '汇川技术', 'low_chase_coil_flow', 'low_chase_coil_flow', 0.76, '2026-12-14', 'PUBLISHED', '低位温和吸筹', '{}'),"
                "('000158', '常山北明', 'capacity_hugging_live', 'capacity_hugging_live', 0.88, '2026-12-14', 'BACKTEST_WATCH', '容量抱团', '{}')"
            )
        )

    res = build_tactical_review(eng, "2026-12-14")
    assert res["holdings_review"]["cash_source"] == "saved_account_cash"
    assert res["holdings_review"]["cash_yuan"] == 47200.0
    vet = res["strategy_vetting"]
    assert vet["slot_budget"]["max_new_slots"] == 1
    assert vet["source_status"]["low_chase_coil_flow"]["count"] == 1
    assert [x["stock_code"] for x in vet["approved_executable"]] == ["300124"]
    assert "低位温和吸筹策略(OOS+1.25%):low_chase_coil_flow" in vet["approved_executable"][0]["sources"]

    # BACKTEST_WATCH must NEVER enter approved_executable, and MUST render explicit OOS warning in Section 5!
    bt_watch = res["ecology_scouting"]["backtest_failed_watch"]
    assert [x["stock_code"] for x in bt_watch] == ["000158"]
    assert bt_watch[0]["oos_net_return_pct"] == -22.86
    md = res["markdown"]
    assert "回测拦截·缩量容量抱团活口" in md
    assert "-22.86%" in md


def test_ample_cash_allows_dual_track_two_slots_and_empty_formal_pool_gives_zero_buys(monkeypatch):
    # Ample cash -> up to 2 slots (1 steady + 1 short-term)
    monkeypatch.setenv("PROBIGA_ACCOUNT_CASH", "180000")
    eng = _create_sqlite_fixture(include_formal_signals=True)
    res = build_tactical_review(eng, "2026-12-14")
    vet = res["strategy_vetting"]
    assert vet["slot_budget"]["max_new_slots"] == 2
    assert len(vet["approved_executable"]) == 2
    tracks = {x["track"] for x in vet["approved_executable"]}
    assert tracks == {"稳健主升轨", "短线弹性轨"}

    # Empty formal pool -> STRICTLY 0 executable buys (never disguises ad-hoc scouting as tradeable!)
    eng_empty = _create_sqlite_fixture(include_formal_signals=False)
    res_empty = build_tactical_review(eng_empty, "2026-12-14")
    assert res_empty["strategy_vetting"]["total_input_count"] == 0
    assert res_empty["strategy_vetting"]["approved_executable"] == []
    assert "新开仓名额 = 0" in res_empty["markdown"]


def test_export_daily_review_appends_ready_tactical_markdown_and_keeps_legacy_unchanged():
    tactical = {"status": "READY", "markdown": "## 🎯 盘后实战总控台\n- 测试正文"}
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
    assert "盘后实战总控台" in exported["text"]


def test_app_js_renders_tactical_review_card():
    js_path = Path(__file__).resolve().parents[1] / "server" / "static" / "js" / "app.js"
    src = js_path.read_text(encoding="utf-8")
    assert "factors.tactical_review" in src
    assert "review-tactical-card" in src


def test_published_review_content_appends_tactical_review_without_breaking_facts_hash():
    from biz.review import daily_reports

    tactical = {"status": "READY", "markdown": "## 🎯 盘后实战总控台\n- 审查正文"}
    digest = {
        "review_date": "2026-12-14",
        "compact_review": "基础事实\n\n" + daily_reports.FACTS_NOTE,
        "factor_validation_json": {"tactical_review": tactical},
    }
    with patch.object(daily_reports, "render_compact_review", return_value="基础事实"):
        out = daily_reports.published_review_content(digest)
    assert out is not None
    assert "基础事实" in out
    assert "## 🎯 盘后实战总控台" in out


def test_published_review_content_accepts_dragon_tiger_evidence_with_facts_only():
    from biz.review import daily_reports

    tactical = {"status": "READY", "markdown": "## 🎯 盘后实战总控台\n- 审查正文"}
    dte = "## 板块与个股强弱｜龙虎榜交叉核对\n\n**巨轮智能（002031）**"
    digest = {
        "review_date": "2026-12-15",
        "compact_review": "基础事实\n\n" + dte + "\n\n" + daily_reports.FACTS_NOTE,
        "factor_validation_json": {
            "dragon_tiger_evidence": {"content": dte},
            "tactical_review": tactical,
        },
    }
    with patch.object(daily_reports, "render_compact_review", return_value="基础事实"):
        out = daily_reports.published_review_content(digest)
    assert out is not None
    assert dte in out
    assert "## 🎯 盘后实战总控台" in out


def test_build_tactical_review_falls_back_to_kline_when_snapshot_not_ready():
    eng = create_engine("sqlite:///:memory:")
    with eng.begin() as conn:
        conn.execute(text(
            "CREATE TABLE sm_stock_snapshot (trade_date TEXT, stock_code TEXT, short_name TEXT, open REAL, high REAL, low REAL, close REAL, pre_close REAL, change_pct REAL, change_3d REAL, change_5d REAL, change_10d REAL, volume REAL, amount REAL, turnover_ratio REAL, main_net_inflow REAL, max_net_inflow REAL, lg_net_inflow REAL, industry TEXT)"
        ))
        conn.execute(text(
            "CREATE TABLE sm_stock_kline (trade_date TEXT, k_type INTEGER, adjust_type INTEGER, stock_code TEXT, short_name TEXT, open REAL, high REAL, low REAL, close REAL, pre_close REAL, change_pct REAL, volume REAL, amount REAL, turnover_ratio REAL)"
        ))
        conn.execute(text(
            "CREATE TABLE sm_stock_capital_flow_daily (trade_date TEXT, stock_code TEXT, main_net_inflow REAL, max_net_inflow REAL, lg_net_inflow REAL)"
        ))
        conn.execute(text(
            "CREATE TABLE si_industry_sw (stock_code TEXT, industry_name TEXT, industry_type TEXT)"
        ))
        conn.execute(text(
            "INSERT INTO sm_stock_kline VALUES ('2026-12-15', 1, 0, '002031', '巨轮智能', 6.1, 6.65, 6.05, 6.65, 6.05, 9.91, 1000000, 1100000000, 12.5)"
        ))
        conn.execute(text(
            "INSERT INTO sm_stock_capital_flow_daily VALUES ('2026-12-15', '002031', 250000000, 180000000, 70000000)"
        ))
        conn.execute(text(
            "INSERT INTO si_industry_sw VALUES ('002031', '机械设备', '申万一级')"
        ))

    with patch("server.common.batch_db.routed_read_engine", side_effect=lambda _s, e: e):
        res = build_tactical_review(eng, "2026-12-15")
    assert res["status"] == "READY"
    assert res["review_date"] == "2026-12-15"
    assert "盘后实战总控台" in res["markdown"]


def test_refresh_tactical_review_if_digest_ready_backfills_empty_pool_and_preserves_decision(monkeypatch):
    """Reproduce 18:00 review vs 18:30 daily_pool desync and verify refresh preserves market_decision."""
    from biz.review import daily_reports

    monkeypatch.setenv("PROBIGA_ACCOUNT_CASH", "180000")
    eng = _create_sqlite_fixture(include_formal_signals=False)
    empty_tr = build_tactical_review(eng, "2026-12-14")
    assert empty_tr["strategy_vetting"]["total_input_count"] == 0

    with eng.begin() as conn:
        conn.execute(text("""
            CREATE TABLE st_quant_review_digest (
                review_date TEXT,
                adjust_type INT,
                publish_status TEXT,
                compact_review TEXT,
                quality_json TEXT,
                market_structure_json TEXT,
                industry_rotation_json TEXT,
                factor_validation_json TEXT
            )
        """))
        quality = {"target_date": "2026-12-14", "source_dates": {"target_bars": "2026-12-14"}}
        factors = {
            "tactical_review": empty_tr,
            "market_decision": {"status": "COMPLETE", "content": "已有解读正文"},
        }
        conn.execute(
            text(
                "INSERT INTO st_quant_review_digest VALUES "
                "('2026-12-14', 0, 'ready', '基础量化事实', :q, '{}', '{}', :f)"
            ),
            {"q": json.dumps(quality), "f": json.dumps(factors, ensure_ascii=False)},
        )
        # Now 18:30 daily_pool persists validated strategy picks
        conn.execute(
            text(
                "INSERT INTO st_screener_candidate_pool VALUES "
                "('300124', '汇川技术', 'low_chase_coil_flow', 'low_chase_coil_flow', 0.85, '2026-12-14', 'PUBLISHED', '低位温和吸筹', '{}')"
            )
        )

    with (
        patch("biz.review.research_flow.routed_read_engine", side_effect=lambda _s, e: e),
        patch.object(daily_reports, "_refresh_deduction_dashboard_cache"),
    ):
        r1 = daily_reports.refresh_tactical_review_if_digest_ready(eng, "2026-12-14")
        assert r1["status"] == "updated"
        assert r1["total_input_count"] == 1
        assert r1["approved_count"] == 1

        # Second call without force skips because pool is now populated
        r2 = daily_reports.refresh_tactical_review_if_digest_ready(eng, "2026-12-14")
        assert r2["status"] == "skipped"
        assert r2["reason"] == "already_populated"

    with eng.connect() as conn:
        row = conn.execute(
            text("SELECT compact_review, factor_validation_json FROM st_quant_review_digest WHERE review_date='2026-12-14'")
        ).mappings().one()
    assert row["compact_review"] == "基础量化事实"
    saved_fv = json.loads(row["factor_validation_json"])
    assert saved_fv["market_decision"]["content"] == "已有解读正文"
    assert saved_fv["tactical_review"]["strategy_vetting"]["source_status"]["low_chase_coil_flow"]["count"] == 1
    assert [x["stock_code"] for x in saved_fv["tactical_review"]["strategy_vetting"]["approved_executable"]] == ["300124"]
