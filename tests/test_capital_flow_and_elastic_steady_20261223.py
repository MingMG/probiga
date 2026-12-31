# -*- coding: utf-8 -*-
"""Regression tests for 2026-12-23 upgrades:
  Task A: 5-tier capital flow breakdown (formatting + indexed batch query + cockpit/pool attachment)
  Task B: Dynamic Elastic+Steady coexistence, 09:26 auction paper entry, and UI cleanup
"""
from __future__ import annotations

from tests.test_unified_paper_causality import freeze_paper, review, seed_paper_minutes

from datetime import datetime
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.pool import StaticPool

from server.engine.gj_live_broker import UNIFIED_SIGNAL_AUTO_ORDER_FROZEN
from server.engine.market_truth import (
    CAPITAL_FLOW_DISCLAIMER,
    attach_capital_flow_breakdown,
    derive_unified_market_decision,
    format_capital_flow_yuan,
)
from server.engine.solo_cockpit import _with_live_quotes
from server.engine.solo_risk_guard import sync_unified_paper_ledger
from server.engine.strategy_four_lanes import score_four_lanes_frame

ROOT = Path(__file__).resolve().parents[1]


def _make_flow_db():
    eng = create_engine(
        "sqlite:///:memory:",
        future=True,
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    with eng.begin() as conn:
        conn.execute(text("""
            CREATE TABLE sm_stock_capital_flow_daily (
                stock_code VARCHAR(16),
                trade_date VARCHAR(10),
                main_net_inflow REAL,
                max_net_inflow REAL,
                lg_net_inflow REAL,
                mid_net_inflow REAL,
                sm_net_inflow REAL
            )
        """))
        conn.execute(text("""
            CREATE TABLE sm_stock_capital_flow_min (
                stock_code VARCHAR(16),
                trade_date VARCHAR(10),
                trade_time VARCHAR(19),
                main_net_inflow REAL,
                max_net_inflow REAL,
                lg_net_inflow REAL,
                mid_net_inflow REAL,
                sm_net_inflow REAL
            )
        """))
        conn.execute(text("""
            CREATE TABLE st_strategy_center_config (
                strategy_key VARCHAR(120) PRIMARY KEY,
                enabled INTEGER DEFAULT 0,
                base_weight REAL DEFAULT 0,
                config_json TEXT,
                version INTEGER DEFAULT 1,
                updated_by VARCHAR(80),
                updated_at TEXT
            )
        """))
        conn.execute(text("""
            CREATE TABLE sm_stock_kline (
                stock_code VARCHAR(16),
                trade_date VARCHAR(10),
                k_type INTEGER DEFAULT 1,
                adjust_type INTEGER DEFAULT 0,
                open REAL, high REAL, low REAL, close REAL,
                volume REAL, amount REAL, change_pct REAL
            )
        """))
        conn.execute(text("CREATE TABLE sm_stock_current (stock_code VARCHAR(16), price REAL, change_pct REAL, snapshot_at VARCHAR(19))"))
        conn.execute(text("CREATE TABLE si_trade_calendar (trade_date VARCHAR(10) PRIMARY KEY, trade_status INTEGER)"))
        conn.execute(text("INSERT INTO si_trade_calendar VALUES ('2026-12-23', 1), ('2026-12-24', 1)"))
    return eng


def test_capital_flow_yuan_formatting():
    assert format_capital_flow_yuan(199_000_000) == "+1.99亿"
    assert format_capital_flow_yuan(-24_600_000) == "-2460万"
    assert format_capital_flow_yuan(523_000) == "+52.3万"
    assert format_capital_flow_yuan(0) == "0"
    assert format_capital_flow_yuan(None) == "—"
    assert format_capital_flow_yuan(float("nan")) == "—"


def test_attach_capital_flow_breakdown_post_close_and_intraday():
    eng = _make_flow_db()
    with eng.begin() as conn:
        # 603667 has settled daily 5-tier on 2026-12-23
        conn.execute(text("""
            INSERT INTO sm_stock_capital_flow_daily VALUES
              ('603667', '2026-12-23', 199000000, 125000000, 74000000, -82000000, -117000000)
        """))
        # 300115 missing daily on 2026-12-23, present in minute table with two timestamps (latest must win)
        conn.execute(text("""
            INSERT INTO sm_stock_capital_flow_min VALUES
              ('300115', '2026-12-23', '2026-12-23 14:30:00', -10000000, -5000000, -5000000, 3000000, 7000000),
              ('300115', '2026-12-23', '2026-12-23 15:00:00', -24600000, -15000000, -9600000, 8200000, 16400000),
              ('603667', '2026-12-23', '2026-12-23 10:15:00', 88000000, 60000000, 28000000, -30000000, -58000000)
        """))

    # 1. Post-close (18:10): 603667 uses daily settled, 300115 falls back to latest minute row (15:00)
    items_pc = [{"stock_code": "603667"}, {"stock_code": "300115"}, {"stock_code": "588000"}]
    meta_pc = attach_capital_flow_breakdown(eng, items_pc, trade_date="2026-12-23", now=datetime(2026, 12, 23, 18, 10))
    assert meta_pc["matched"] == 2
    cf_603 = items_pc[0]["capital_flow_breakdown"]
    assert cf_603["available"] is True
    assert cf_603["flow_source"] == "sm_stock_capital_flow_daily"
    assert cf_603["main_label"] == "主力 +1.99亿"
    assert "超大 +1.25亿" in cf_603["detail_label"] and "小 -1.17亿" in cf_603["detail_label"]
    assert cf_603["disclaimer"] == CAPITAL_FLOW_DISCLAIMER

    cf_300 = items_pc[1]["capital_flow_breakdown"]
    assert cf_300["available"] is True
    assert cf_300["flow_source"] == "sm_stock_capital_flow_min"
    assert cf_300["main_label"] == "主力 -2460万"
    assert cf_300["flow_time"] == "2026-12-23 15:00"

    cf_etf = items_pc[2]["capital_flow_breakdown"]
    assert cf_etf["available"] is False and cf_etf["flow_source"] == "unavailable"

    # 2. Intraday (10:20): live sm_stock_capital_flow_min takes priority for 603667
    items_live = [{"stock_code": "603667"}]
    attach_capital_flow_breakdown(eng, items_live, trade_date="2026-12-23", now=datetime(2026, 12, 23, 10, 20))
    cf_live = items_live[0]["capital_flow_breakdown"]
    assert cf_live["flow_source"] == "sm_stock_capital_flow_min"
    assert cf_live["main_label"] == "主力 +8800万"
    assert cf_live["flow_time"] == "2026-12-23 10:15"


def test_elastic_steady_dynamic_coexistence_and_v2_first_board_relay():
    # RED extreme crash -> 0% / 0 picks
    dec_red = derive_unified_market_decision(
        {"up_coverage_pct": 9.0, "return_median_pct": -3.9, "limit_up_count": 5, "limit_down_count": 85, "non_st_limit_down_count": 70},
    )
    assert dec_red["action_policy"]["position_cap_pct"] == 0
    assert dec_red["action_policy"]["elastic_ratio_pct"] == 0
    assert dec_red["action_policy"]["steady_ratio_pct"] == 0

    # EBB defensive -> 30% Elastic + 70% Steady, both coexist under <=15% total cap
    dec_ebb = derive_unified_market_decision(
        {"up_coverage_pct": 28.0, "return_median_pct": -0.9, "limit_up_count": 38, "limit_down_count": 15, "non_st_limit_down_count": 9, "max_boards": 3},
        sentiment={"cycle": "EBB", "label": "退潮防守期"},
    )
    pol_ebb = dec_ebb["action_policy"]
    assert pol_ebb["position_cap_pct"] == 15
    assert pol_ebb["elastic_ratio_pct"] == 30 and pol_ebb["steady_ratio_pct"] == 70
    assert set(pol_ebb["active_styles"]) == {"swing", "short_term"}

    # Frame with 2 verified V2 midcap first-board relay stocks + 6 low-chase steady pullback stocks
    rows = [
        # Non-one-word midcap first board (3.2亿, +10%, prior_lu_10d=0) -> ELASTIC
        {
            "stock_code": "002555", "short_name": "首板先锋A", "industry": "机器人",
            "open": 10.2, "high": 11.0, "low": 10.1, "close": 11.0, "change_pct": 10.0,
            "amount": 3.2e8, "turnover_ratio": 7.0, "ma5": 10.1, "ma10": 9.9, "ma20": 9.7, "ma60": 9.3,
            "amount_ma5": 1.6e8, "amount_ma20": 1.5e8, "pct_5": 6.0, "ret_10d_prev": 4.0, "prior_lu_10d": 0.0,
            "volatility_20": 2.6, "high_20": 11.0, "high_60": 11.2, "low_20": 9.4,
            "main_net_inflow": 6e7, "flow_5d": 8e7, "flow_20d": 1.1e8, "zt_5d": 1.0,
        },
        {
            "stock_code": "002556", "short_name": "首板先锋B", "industry": "机器人",
            "open": 12.1, "high": 13.2, "low": 12.0, "close": 13.2, "change_pct": 10.0,
            "amount": 2.8e8, "turnover_ratio": 6.5, "ma5": 12.1, "ma10": 11.9, "ma20": 11.6, "ma60": 11.0,
            "amount_ma5": 1.5e8, "amount_ma20": 1.4e8, "pct_5": 5.0, "ret_10d_prev": 2.0, "prior_lu_10d": 0.0,
            "volatility_20": 2.5, "high_20": 13.2, "high_60": 13.5, "low_20": 11.2,
            "main_net_inflow": 5e7, "flow_5d": 7e7, "flow_20d": 1.0e8, "zt_5d": 1.0,
        },
    ]
    for i in range(1, 7):
        rows.append({
            "stock_code": f"6005{i:02d}", "short_name": f"稳健趋势{i}", "industry": f"行业{i}",
            "open": 20.0, "high": 20.5, "low": 19.8, "close": 20.3, "change_pct": 1.2,
            "amount": 2.4e8 + i * 1e7, "turnover_ratio": 2.8,
            "ma5": 20.1, "ma10": 19.9, "ma20": 19.5, "ma60": 18.8,
            "amount_ma5": 2.9e8, "amount_ma20": 2.7e8, "pct_5": 2.0, "ret_10d_prev": 3.0, "prior_lu_10d": 0.0,
            "volatility_20": 1.8, "high_20": 20.8, "high_60": 21.2, "low_20": 19.0,
            "main_net_inflow": 3.5e7 + i * 2e6, "flow_5d": 9e7 + i * 3e6, "flow_20d": 1.8e8, "zt_5d": 0.0,
        })

    res = score_four_lanes_frame(pd.DataFrame(rows), action_policy=pol_ebb, trade_date="2026-12-23", top_n=6, min_quality_score=55.0)
    by_code = {it["stock_code"]: it for it in res["flat_items"]}
    assert "002555" in by_code
    assert by_code["002555"]["style_bucket"] == "ELASTIC"
    assert by_code["002555"]["style_bucket_label"] == "⚡ 弹性试错"
    steady_picks = [it for it in res["flat_items"] if it["style_bucket"] == "STEADY"]
    elastic_picks = [it for it in res["flat_items"] if it["style_bucket"] == "ELASTIC"]
    assert len(elastic_picks) >= 1 and len(steady_picks) >= 1
    assert all(it["style_bucket_label"] == "🛡️ 稳健趋势" for it in steady_picks)


def test_unified_paper_ledger_0926_auction_only_and_cockpit_separation():
    assert UNIFIED_SIGNAL_AUTO_ORDER_FROZEN is True
    eng = _make_flow_db()
    with eng.begin() as conn:
        conn.execute(text("""
            INSERT INTO sm_stock_capital_flow_daily VALUES
              ('603667', '2026-12-23', 120000000, 80000000, 40000000, -50000000, -70000000),
              ('002555', '2026-12-23', 65000000, 45000000, 20000000, -25000000, -40000000)
        """))

    truth = {"trade_date": "2026-12-23", "applicable_trade_date": "2026-12-24", "no_trade_gate": {"no_trade": False}, "metrics": {"return_median_pct": 0.5}}
    pool = {
        "trade_date": "2026-12-23",
        "execution_date": "2026-12-24",
        "flat_items": [
            {
                "stock_code": "002555", "stock_name": "首板先锋A", "lane": "short_term", "lane_name": "短线",
                "style_bucket": "ELASTIC", "style_bucket_label": "⚡ 弹性试错",
                "close": 11.0, "auction_open": 11.25, "hard_stop_price": 10.4, "take_profit_1": 12.8,
                "auction_status": "EXECUTABLE",
            },
            {
                "stock_code": "600501", "stock_name": "稳健趋势1", "lane": "swing", "lane_name": "波段",
                "style_bucket": "STEADY", "style_bucket_label": "🛡️ 稳健趋势",
                "close": 20.3, "auction_open": 20.1, "hard_stop_price": 19.0, "take_profit_1": 22.8,
                "auction_status": "EXECUTABLE",
            },
            {
                "stock_code": "600502", "stock_name": "高开作废", "lane": "swing", "lane_name": "波段",
                "style_bucket": "STEADY", "style_bucket_label": "🛡️ 稳健趋势",
                "close": 20.0, "auction_open": 21.8, "hard_stop_price": 18.8, "take_profit_1": 22.5,
                "auction_status": "INVALIDATED",
            },
        ],
    }
    caps = {"effective_position_cap_pct": 40, "effective_single_cap_pct": 20}

    # 18:15 post-close review MUST NOT open positions
    after_review = sync_unified_paper_ledger(eng, market_truth=truth, action_pool=pool, effective_caps=caps, mode="review")
    assert after_review["open_positions_count"] == 0

    # Freeze both EXECUTABLE targets and skip INVALIDATED. Only review can settle at a later minute.
    seed_paper_minutes(eng, {
        ("002555", "2026-12-24"): (11, [11.28]), ("600501", "2026-12-24"): (20.3, [20.15]),
    })
    after_auc = freeze_paper(eng, market_truth=truth, action_pool=pool, effective_caps=caps, mode="auction")
    assert not after_auc["open_positions"] and len(after_auc["pending_orders"]) == 2
    after_fill = review(eng, "2026-12-24")
    by_code = {p["stock_code"]: p for p in after_fill["open_positions"]}
    assert set(by_code.keys()) == {"002555", "600501"}
    assert by_code["002555"]["entry_price"] == 11.28 and by_code["002555"]["entry_date"] == "2026-12-24"
    assert by_code["002555"]["style_bucket"] == "ELASTIC"
    assert by_code["600501"]["entry_price"] == 20.15 and by_code["600501"]["style_bucket"] == "STEADY"

    # Cockpit _with_live_quotes separates PAPER_V2 and attaches capital_flow_breakdown to candidates & real holdings
    raw_cockpit = {
        "status": "ok",
        "trade_date": "2026-12-23",
        "close_trade_date": "2026-12-23",
        "applicable_trade_date": "2026-12-24",
        "playbooks": {
            "dragons": [{"stock_code": "002555", "stock_name": "首板先锋A", "lane": "short_term", "close": 11.0, "change_pct": 10.0}],
            "pullbacks": [],
        },
        "all_weather": {"candidates": []},
        "holdings_guard": {
            "count": 2,
            "alert_count": 0,
            "items": [
                {"stock_code": "603667", "stock_name": "五洲新春", "source": "USER_MAIN_PORTFOLIO", "severity": "safe"},
                {"stock_code": "601398", "stock_name": "工商银行", "source": "PAPER_V2", "severity": "safe"},
            ],
        },
        "daily_playbook": {
            "real_holdings_diagnosis": [{"stock_code": "603667", "stock_name": "五洲新春", "source": "USER_MAIN_PORTFOLIO"}],
        },
    }
    out = _with_live_quotes(eng, raw_cockpit)
    assert [h["stock_code"] for h in out["holdings_guard"]["items"]] == ["603667"]
    assert [h["stock_code"] for h in out["holdings_guard"]["legacy_paper_v2_items"]] == ["601398"]
    assert out["holdings_guard"]["items"][0]["capital_flow_breakdown"]["main_label"] == "主力 +1.20亿"
    assert out["daily_playbook"]["real_holdings_diagnosis"][0]["capital_flow_breakdown"]["main_label"] == "主力 +1.20亿"
    assert out["playbooks"]["dragons"][0]["capital_flow_breakdown"]["main_label"] == "主力 +6500万"
    assert out["playbooks"]["dragons"][0]["style_bucket"] == "ELASTIC"

    # index.html static JS cache-bust & 2-tab portfolio workspace verification
    index_html = (ROOT / "server/static/index.html").read_text(encoding="utf-8")
    for js_name in ("strategy-today.js", "solo-cockpit.js", "ui-shell.js", "app.js"):
        assert f"/static/js/{js_name}?v=202612" in index_html
    ui_shell_src = (ROOT / "server/static/js/ui-shell.js").read_text(encoding="utf-8")
    pf_block = ui_shell_src.split("id: 'portfolio'", 1)[1].split("id: 'intel'", 1)[0]
    assert "我的实盘持仓" in pf_block and "统一模拟盘" in pf_block
    for removed in ("trading-v3-positions", "qmt-strategy-results", "sim-trade"):
        assert f"id: '{removed}'" not in pf_block
