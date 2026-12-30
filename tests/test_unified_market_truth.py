# -*- coding: utf-8 -*-
from __future__ import annotations

from datetime import date, timedelta
from types import SimpleNamespace

from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, text
from sqlalchemy.pool import StaticPool

from server.common.battle_chain_delivery import (
    dispatch_battle_chain,
    load_unified_battle_bundle,
    render_battle_chain_markdown,
)
from server.engine.market_events import classify_event_item
from server.engine.market_truth import (
    ALL_LANES,
    TRUTH_LATEST_KEY,
    _kv_read,
    build_market_truth_snapshot,
    classify_market_state,
    classify_sentiment_cycle,
    collect_market_metrics,
    derive_unified_market_decision,
    evaluate_no_trade_gate,
    transition_market_state,
)
from server.engine.strategy_four_lanes import (
    build_four_lane_pool,
    compute_four_lane_scorecard,
    confirm_auction_pool,
    evaluate_holding_handoffs,
    score_four_lanes_frame,
)


def _sqlite_market_db():
    engine = create_engine(
        "sqlite:///:memory:",
        future=True,
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    with engine.begin() as conn:
        conn.execute(text("""
            CREATE TABLE st_strategy_center_config (
                strategy_key VARCHAR(40) PRIMARY KEY,
                enabled INTEGER NOT NULL DEFAULT 1,
                base_weight REAL NOT NULL DEFAULT 1.0,
                config_json TEXT,
                version INTEGER NOT NULL DEFAULT 1,
                updated_by VARCHAR(80),
                updated_at DATETIME
            )
        """))
        conn.execute(text("CREATE TABLE si_trade_calendar (trade_date DATE PRIMARY KEY, trade_status INTEGER NOT NULL)"))
        conn.execute(text("""
            CREATE TABLE sm_stock_kline (
                stock_code VARCHAR(16), trade_date DATE, k_type INT, adjust_type INT,
                open REAL, high REAL, low REAL, close REAL, pre_close REAL,
                change_pct REAL, volume REAL, amount REAL
            )
        """))
        conn.execute(text("""
            CREATE TABLE sm_stock_snapshot (
                stock_code VARCHAR(16) PRIMARY KEY, short_name VARCHAR(64), industry VARCHAR(64),
                open REAL, price REAL, pre_close REAL, change_pct REAL,
                main_net_inflow REAL, turnover_ratio REAL, change_5d REAL, market_cap REAL,
                is_holding INT DEFAULT 0
            )
        """))
        conn.execute(text("""
            CREATE TABLE sm_stock_capital_flow_daily (
                stock_code VARCHAR(16), trade_date DATE, main_net_inflow REAL
            )
        """))
        conn.execute(text("CREATE TABLE sm_concept_east_kline (index_code VARCHAR(32), trade_date DATE, k_type INT, change_pct REAL, amount REAL, close REAL)"))
        conn.execute(text("CREATE TABLE si_concept_code_east (concept_code VARCHAR(32) PRIMARY KEY, name VARCHAR(64))"))
        conn.execute(text("CREATE TABLE sm_concept_capital_flow_east (days_type INT, index_code VARCHAR(32), index_name VARCHAR(64), main_net_inflow REAL, snapshot_at DATETIME)"))
        conn.execute(text("CREATE TABLE si_concept_constituent_east (concept_code VARCHAR(32), stock_code VARCHAR(16), short_name VARCHAR(64))"))
        conn.execute(text("CREATE TABLE st_quant_review_digest (review_date DATE PRIMARY KEY, market_structure_json TEXT)"))
        conn.execute(text("CREATE TABLE st_news_flash (title TEXT, content TEXT, publish_time DATETIME, stocks TEXT)"))
        conn.execute(text("CREATE TABLE si_notice_eastmoney (stock_code VARCHAR(16), title TEXT, notice_date DATE)"))

        # Populate 30 trading days of clean synthetic bars for 4 stocks + 1 concept
        start = date(2026, 11, 2)
        days = []
        cur = start
        while len(days) < 30:
            if cur.weekday() < 5:
                days.append(cur)
                conn.execute(text("INSERT INTO si_trade_calendar VALUES (:d, 1)"), {"d": cur.isoformat()})
            cur += timedelta(days=1)

        conn.execute(text("INSERT INTO si_concept_code_east VALUES ('BK_AI', '算力芯片')"))
        for idx_d, d in enumerate(days):
            ds = d.isoformat()
            # Concept strong in recent days
            c_pct = 3.8 if idx_d >= 25 else 0.4
            conn.execute(text("INSERT INTO sm_concept_east_kline VALUES ('BK_AI', :d, 1, :p, 8000000000, :cl)"),
                         {"d": ds, "p": c_pct, "cl": 1000.0 + idx_d * 5.0})
            # 000001: dragon limit-up leader; 000002: swing pullback; 000003: breakout main_wave; 000004: second limit-up
            for code, name, base_p, last_pct, vol_scale in [
                ("000001", "龙头科技", 10.0, 10.0, 2.0),
                ("000002", "波段承接", 20.0, -0.8, 0.7),
                ("000003", "主升中军", 30.0, 3.2, 1.6),
                ("000004", "算力二板", 15.0, 10.0, 1.4),
            ]:
                # Smooth rising trend, final day matches role
                px = base_p * (1.0 + 0.005 * idx_d)
                prev = base_p * (1.0 + 0.005 * max(0, idx_d - 1))
                if idx_d == 25:
                    pct = last_pct
                    cl = prev * (1.0 + pct / 100.0)
                    op = prev * (1.01 if pct >= 0 else 0.995)
                    hi = max(op, cl)
                    lo = min(op, cl)
                    vol = 1000000 * vol_scale
                    amt = 600000000 * vol_scale
                else:
                    pct = 0.5 if idx_d < 25 else 2.5
                    cl = prev * (1.0 + pct / 100.0)
                    op = prev * 1.002
                    hi = cl * 1.01
                    lo = op * 0.995
                    vol = 1000000
                    amt = 600000000
                conn.execute(
                    text("INSERT INTO sm_stock_kline VALUES (:c,:d,1,0,:op,:hi,:lo,:cl,:pre,:pct,:vol,:amt)"),
                    {"c": code, "d": ds, "op": op, "hi": hi, "lo": lo, "cl": cl, "pre": prev, "pct": pct, "vol": vol, "amt": amt},
                )
                conn.execute(
                    text("INSERT INTO sm_stock_capital_flow_daily VALUES (:c,:d,120000000)"),
                    {"c": code, "d": ds},
                )
        for code, name in [("000001", "龙头科技"), ("000002", "波段承接"), ("000003", "主升中军"), ("000004", "算力二板")]:
            conn.execute(text("INSERT INTO si_concept_constituent_east VALUES ('BK_AI', :c, :n)"), {"c": code, "n": name})
            conn.execute(
                text("INSERT INTO sm_stock_snapshot VALUES (:c,:n,'算力芯片',11.0,11.0,10.0,5.0,120000000,6.5,5.0,20000000000,0)"),
                {"c": code, "n": name},
            )
        conn.execute(text("INSERT INTO sm_concept_capital_flow_east VALUES (1,'BK_AI','算力芯片',500000000,'2026-12-07 15:00:00')"))
        conn.execute(text("INSERT INTO st_news_flash VALUES ('央行宣布降准0.5个百分点利好算力芯片','重磅政策释放流动性','2026-12-07 08:10:00','000001')"))
    return engine, days


def test_sentiment_hysteresis_and_no_trade_gate():
    # EBB cycle stays EBB on a single mild bounce (anti-whipsaw)
    prev_ebb = {"sentiment": {"cycle": "EBB", "repair_streak": 0}}
    mild_day = {"up_coverage_pct": 52.0, "return_median_pct": 0.2, "limit_up_count": 40, "limit_down_count": 8, "broken_rate_pct": 25.0, "max_boards": 3, "amount_change_pct": 2.0}
    s1 = classify_sentiment_cycle(mild_day, previous_truth=prev_ebb, mainline_count=1)
    assert s1["cycle"] == "EBB"
    assert s1["repair_streak"] == 1

    # Second consecutive mild day exits EBB -> START
    s2 = classify_sentiment_cycle(mild_day, previous_truth={"sentiment": s1}, mainline_count=1)
    assert s2["cycle"] == "START"

    # EBB defensive cycle -> YELLOW (<=15%, elastic 30% + steady 70% coexistence), NOT RED
    gate_ebb = evaluate_no_trade_gate(
        sentiment={"cycle": "EBB", "label": "退潮防守期", "position_cap_pct": 15},
        metrics={"up_coverage_pct": 25.0, "return_median_pct": -2.1, "negative_median_streak": 3},
        mainlines=[],
    )
    assert gate_ebb["light"] == "YELLOW"
    assert gate_ebb["no_trade"] is False
    assert gate_ebb["position_cap_pct"] == 15
    assert gate_ebb["elastic_ratio_pct"] == 30 and gate_ebb["steady_ratio_pct"] == 70
    assert set(gate_ebb["allowed_lanes"]) == {"swing", "short_term"}
    assert set(gate_ebb["frozen_lanes"]) == {"main_wave", "mainline"}

    # Extreme crash / black swan -> RED (0% cap, all lanes frozen)
    gate_red = evaluate_no_trade_gate(
        sentiment={"cycle": "EBB", "label": "退潮防守期", "position_cap_pct": 15},
        metrics={"up_coverage_pct": 10.0, "return_median_pct": -3.8, "limit_down_count": 80, "non_st_limit_down_count": 65},
        mainlines=[],
    )
    assert gate_red["light"] == "RED"
    assert gate_red["no_trade"] is True
    assert gate_red["position_cap_pct"] == 0
    assert set(gate_red["frozen_lanes"]) == set(ALL_LANES)

    # Absorbed V2 transition helper remains functional after deleting market_state_v2.py
    v2 = transition_market_state({"risk_score": 85, "market_change_pct": -3.5, "breadth_pct": 15, "trend_score": 20, "switch_score": 60})
    assert v2["final_state"] == "extreme_event"
    assert classify_market_state({})["candidate_state"] == "unknown"


def _sample_scoring_frame():
    import pandas as pd

    rows = []
    for i in range(1, 13):
        rows.append({
            "stock_code": f"6001{i:02d}",
            "short_name": f"测试标的{i}",
            "industry": "算力芯片" if i <= 4 else f"行业{i}",
            "open": 10.0, "high": 10.6, "low": 9.9, "close": 10.5,
            "change_pct": 3.5 if i <= 4 else 1.2,
            "amount": float(300_000_000 + i * 25_000_000),
            "turnover_ratio": 5.0,
            "ma5": 10.1, "ma10": 9.9, "ma20": 9.5, "ma60": 9.0,
            "amount_ma5": 200_000_000.0, "amount_ma20": 180_000_000.0,
            "pct_5": 4.0, "volatility_20": 2.2,
            "high_20": 10.6, "high_60": 10.8, "low_20": 9.2,
            "main_net_inflow": float(35_000_000 + i * 3_000_000),
            "flow_5d": float(70_000_000 + i * 4_000_000),
            "flow_20d": float(120_000_000 + i * 5_000_000),
            "zt_5d": 1.0 if i <= 4 else 0.0,
        })
    return pd.DataFrame(rows)


def test_unified_truth_table_six_scenarios_and_20261221_regression():
    """Full 6-regime state machine regression: light, cap, open/frozen lanes, and pool 100% consistent."""
    df = _sample_scoring_frame()
    ml_map = {"600101": "算力芯片", "600102": "算力芯片", "600103": "人形机器人"}
    active_mls = [
        {"concept_code": "BK1", "name": "算力芯片", "stage": "START"},
        {"concept_code": "BK2", "name": "人形机器人", "stage": "FERMENT"},
        {"concept_code": "BK3", "name": "商业航天", "stage": "START"},
    ]

    def _assert_invariants(dec: dict, pool_res: dict):
        gate = dec["no_trade_gate"]
        pol = dec["action_policy"]
        assert gate["light"] == pol["light"]
        assert gate["no_trade"] == pol["no_trade"] == (gate["light"] == "RED")
        assert gate["position_cap_pct"] == pol["position_cap_pct"]
        assert set(pol["active_styles"]) & set(gate["frozen_lanes"]) == set()
        assert set(pool_res["active_styles"]) <= set(pol["active_styles"])
        # Zero candidates may EVER appear in any frozen lane!
        for fl in gate["frozen_lanes"]:
            assert len(pool_res["lanes"][fl]) == 0, f"frozen lane {fl} leaked picks!"

    # 1. Extreme crash / black swan / intraday avalanche -> RED (0% cap, all frozen, 0 picks)
    dec_crash = derive_unified_market_decision(
        {"up_coverage_pct": 8.0, "return_median_pct": -3.8, "limit_up_count": 6, "limit_down_count": 90, "non_st_limit_down_count": 72},
        mainlines=active_mls,
    )
    pool_crash = score_four_lanes_frame(df, action_policy=dec_crash["action_policy"], mainline_code_to_name=ml_map, trade_date="2026-12-21", min_quality_score=40.0)
    _assert_invariants(dec_crash, pool_crash)
    assert dec_crash["no_trade_gate"]["light"] == "RED"
    assert dec_crash["no_trade_gate"]["position_cap_pct"] == 0
    assert set(dec_crash["no_trade_gate"]["frozen_lanes"]) == set(ALL_LANES)
    assert pool_crash["flat_items"] == []

    dec_swan = derive_unified_market_decision(
        {"up_coverage_pct": 62.0, "return_median_pct": 0.9, "limit_up_count": 70, "limit_down_count": 5, "non_st_limit_down_count": 2},
        mainlines=active_mls,
        external_gate={"worst_name": "纳指", "worst_change_pct": -3.2, "major_bearish_event": False},
    )
    pool_swan = score_four_lanes_frame(df, action_policy=dec_swan["action_policy"], mainline_code_to_name=ml_map, trade_date="2026-12-21", min_quality_score=40.0)
    _assert_invariants(dec_swan, pool_swan)
    assert dec_swan["no_trade_gate"]["light"] == "RED" and pool_swan["flat_items"] == []

    dec_avalanche = derive_unified_market_decision(
        {"up_coverage_pct": 55.0, "return_median_pct": 0.4, "limit_up_count": 50, "limit_down_count": 5, "non_st_limit_down_count": 2},
        mainlines=active_mls,
        intraday_snapshot={"up_pct_drop_from_open": 30.0, "down_count": 4300},
    )
    assert dec_avalanche["no_trade_gate"]["light"] == "RED" and dec_avalanche["no_trade_gate"]["position_cap_pct"] == 0

    # 2. EBB退潮防守期 -> YELLOW, cap<=15% (single<=5%), elastic 30% + steady 70%, never RED / 今日不宜出手
    dec_ebb = derive_unified_market_decision(
        {"up_coverage_pct": 29.2, "return_median_pct": -0.82, "limit_up_count": 42, "limit_down_count": 18, "non_st_limit_down_count": 10, "max_boards": 4, "prev_zt_avg_chg_pct": 1.5},
        sentiment={"cycle": "EBB", "label": "退潮防守期", "position_cap_pct": 15},
        mainlines=active_mls,
    )
    pool_ebb = score_four_lanes_frame(df, action_policy=dec_ebb["action_policy"], mainline_code_to_name=ml_map, trade_date="2026-12-18", min_quality_score=40.0)
    _assert_invariants(dec_ebb, pool_ebb)
    assert dec_ebb["no_trade_gate"]["light"] == "YELLOW"
    assert dec_ebb["no_trade_gate"]["position_cap_pct"] == 15
    assert dec_ebb["action_policy"]["single_stock_cap_pct"] == 5
    assert set(dec_ebb["action_policy"]["active_styles"]) == {"swing", "short_term"}
    assert dec_ebb["action_policy"]["elastic_ratio_pct"] == 30 and dec_ebb["action_policy"]["steady_ratio_pct"] == 70
    assert "今日不宜出手" not in dec_ebb["no_trade_gate"]["headline"]
    assert "逆势抗跌低吸" in dec_ebb["no_trade_gate"]["headline"]
    assert len(pool_ebb["lanes"]["main_wave"]) == 0  # Strictly zero frozen-lane leaks!
    assert {it["style_bucket"] for it in pool_ebb["flat_items"]} == {"ELASTIC", "STEADY"}

    # 3. ICE 极端冰点期 -> YELLOW, cap<=20%, elastic 40% + steady 60%
    dec_ice = derive_unified_market_decision(
        {"up_coverage_pct": 16.5, "return_median_pct": -2.1, "limit_up_count": 22, "limit_down_count": 32, "non_st_limit_down_count": 22, "max_boards": 2},
        mainlines=[],
    )
    pool_ice = score_four_lanes_frame(df, action_policy=dec_ice["action_policy"], mainline_code_to_name=ml_map, trade_date="2026-12-17", min_quality_score=40.0)
    _assert_invariants(dec_ice, pool_ice)
    assert dec_ice["sentiment"]["cycle"] == "ICE"
    assert dec_ice["no_trade_gate"]["light"] == "YELLOW"
    assert dec_ice["no_trade_gate"]["position_cap_pct"] == 20
    assert set(dec_ice["action_policy"]["active_styles"]) == {"swing", "short_term"}
    assert dec_ice["action_policy"]["elastic_ratio_pct"] == 40 and dec_ice["action_policy"]["steady_ratio_pct"] == 60

    # 4. Real 2026-12-21 data: 84.2% up + 117 ZT + 23 DT (many ST) + flat vol -> exits EBB into START (cap 30%, NOT RED!)
    prev_ebb = {"sentiment": {"cycle": "EBB", "repair_streak": 0}}
    metrics_1221 = {
        "up_coverage_pct": 84.2,
        "return_median_pct": 1.45,
        "limit_up_count": 117,
        "limit_down_count": 23,
        "non_st_limit_up_count": 98,
        "non_st_limit_down_count": 6,
        "max_boards": 5,
        "broken_rate_pct": 22.0,
        "amount_change_pct": 2.1,  # flat volume < 8%
        "prev_up_coverage_pct": 29.2,
    }
    sent_1221 = classify_sentiment_cycle(metrics_1221, previous_truth=prev_ebb, mainline_count=3)
    assert sent_1221["cycle"] == "START"
    assert sent_1221["flat_vol_rebound_day1"] is True
    assert "平量普反首日·待次日补量承接确认" in sent_1221["label"]
    # Even if non_st_limit_down_count wasn't passed, ZT >= 3 * DT (117 >= 69) STILL exits EBB!
    sent_1221_ratio = classify_sentiment_cycle(
        {k: v for k, v in metrics_1221.items() if not k.startswith("non_st_")},
        previous_truth=prev_ebb,
        mainline_count=3,
    )
    assert sent_1221_ratio["cycle"] == "START"

    dec_1221 = derive_unified_market_decision(metrics_1221, sentiment=sent_1221, mainlines=active_mls)
    pool_1221 = score_four_lanes_frame(df, action_policy=dec_1221["action_policy"], mainline_code_to_name=ml_map, trade_date="2026-12-21", min_quality_score=40.0)
    _assert_invariants(dec_1221, pool_1221)
    assert dec_1221["no_trade_gate"]["light"] == "GREEN"
    assert dec_1221["no_trade_gate"]["no_trade"] is False
    assert dec_1221["no_trade_gate"]["position_cap_pct"] == 30
    assert "平量普反首日·待次日补量承接确认" in dec_1221["no_trade_gate"]["headline"]
    assert "今日不宜出手" not in dec_1221["no_trade_gate"]["headline"]
    assert set(dec_1221["action_policy"]["active_styles"]) == {"short_term", "mainline", "swing"}
    assert dec_1221["no_trade_gate"]["frozen_lanes"] == ["main_wave"]

    # START with volume expansion (>=8%) -> cap 40%
    metrics_start_vol = {**metrics_1221, "amount_change_pct": 14.5}
    sent_start_vol = classify_sentiment_cycle(metrics_start_vol, previous_truth=prev_ebb, mainline_count=3)
    assert sent_start_vol["cycle"] == "START" and sent_start_vol["flat_vol_rebound_day1"] is False
    dec_start_vol = derive_unified_market_decision(metrics_start_vol, sentiment=sent_start_vol, mainlines=active_mls)
    assert dec_start_vol["no_trade_gate"]["light"] == "GREEN"
    assert dec_start_vol["no_trade_gate"]["position_cap_pct"] == 40

    # 5. FERMENT 主升发酵期 -> GREEN, cap 50%-70%, ALL 4 lanes open!
    metrics_ferment = {
        "up_coverage_pct": 72.0, "return_median_pct": 1.2, "limit_up_count": 95,
        "limit_down_count": 4, "non_st_limit_down_count": 1, "max_boards": 6,
        "broken_rate_pct": 24.0, "amount_change_pct": 12.0, "prev_up_coverage_pct": 68.0,
    }
    sent_ferm = classify_sentiment_cycle(metrics_ferment, previous_truth={"sentiment": {"cycle": "START", "repair_streak": 1}}, mainline_count=3)
    assert sent_ferm["cycle"] == "FERMENT"
    dec_ferm = derive_unified_market_decision(metrics_ferment, sentiment=sent_ferm, mainlines=active_mls)
    pool_ferm = score_four_lanes_frame(df, action_policy=dec_ferm["action_policy"], mainline_code_to_name=ml_map, trade_date="2026-12-22", min_quality_score=40.0)
    _assert_invariants(dec_ferm, pool_ferm)
    assert dec_ferm["no_trade_gate"]["light"] == "GREEN"
    assert 50 <= dec_ferm["no_trade_gate"]["position_cap_pct"] <= 70
    assert set(dec_ferm["action_policy"]["active_styles"]) == set(ALL_LANES)
    assert dec_ferm["no_trade_gate"]["frozen_lanes"] == []

    # 6. CLIMAX 高潮分化期 -> YELLOW, cap<=30%, elastic 35% + steady 65%, main_wave frozen
    metrics_climax = {
        "up_coverage_pct": 52.0, "return_median_pct": 0.1, "limit_up_count": 98,
        "limit_down_count": 12, "non_st_limit_down_count": 8, "max_boards": 7,
        "broken_rate_pct": 43.5, "amount_change_pct": 15.0, "prev_up_coverage_pct": 76.0,
    }
    sent_clx = classify_sentiment_cycle(metrics_climax, previous_truth={"sentiment": {"cycle": "FERMENT", "repair_streak": 3}}, mainline_count=2)
    assert sent_clx["cycle"] == "CLIMAX"
    dec_clx = derive_unified_market_decision(metrics_climax, sentiment=sent_clx, mainlines=active_mls)
    pool_clx = score_four_lanes_frame(df, action_policy=dec_clx["action_policy"], mainline_code_to_name=ml_map, trade_date="2026-12-23", min_quality_score=40.0)
    _assert_invariants(dec_clx, pool_clx)
    assert dec_clx["no_trade_gate"]["light"] == "YELLOW"
    assert dec_clx["no_trade_gate"]["position_cap_pct"] == 30
    assert set(dec_clx["action_policy"]["active_styles"]) == {"swing", "short_term", "mainline"}
    assert set(dec_clx["no_trade_gate"]["frozen_lanes"]) == {"main_wave"}
    assert dec_clx["action_policy"]["elastic_ratio_pct"] == 35 and dec_clx["action_policy"]["steady_ratio_pct"] == 65


def test_collect_market_metrics_excludes_st_and_historical_build_does_not_clobber_latest():
    engine, days = _sqlite_market_db()
    d_latest = days[26].isoformat()
    d_hist = days[24].isoformat()
    with engine.begin() as conn:
        # Insert 1 ST limit-down (-5.0%) and 1 ST limit-up (+5.0%) on d_latest
        conn.execute(
            text("INSERT INTO sm_stock_snapshot VALUES ('000998','*ST风险','综合',4.75,4.75,5.0,-5.0,0,1.0,-5.0,1e9,0)")
        )
        conn.execute(
            text("INSERT INTO sm_stock_snapshot VALUES ('000999','ST涨停','综合',5.25,5.25,5.0,5.0,0,1.0,5.0,1e9,0)")
        )
        conn.execute(
            text("INSERT INTO sm_stock_kline VALUES ('000998',:d,1,0,4.75,4.75,4.75,4.75,5.0,-5.0,1000,500000)"),
            {"d": d_latest},
        )
        conn.execute(
            text("INSERT INTO sm_stock_kline VALUES ('000999',:d,1,0,5.25,5.25,5.25,5.25,5.0,5.0,1000,500000)"),
            {"d": d_latest},
        )
    m = collect_market_metrics(engine, d_latest)
    assert m["limit_down_count"] == 1 and m["non_st_limit_down_count"] == 0
    assert m["limit_up_count"] == 1 and m["non_st_limit_up_count"] == 0

    t_latest = build_market_truth_snapshot(engine, trade_date=d_latest, persist=True, force=True)
    assert t_latest["close_trade_date"] == d_latest
    assert t_latest["applicable_trade_date"] == days[27].isoformat()
    # Building an older historical date must NOT overwrite _market_truth_latest!
    t_hist = build_market_truth_snapshot(engine, trade_date=d_hist, persist=True, force=True)
    assert t_hist["close_trade_date"] == d_hist
    assert _kv_read(engine, TRUTH_LATEST_KEY)["trade_date"] == d_latest

    # Stale v1 cached snapshot must auto-upgrade to v2 when loaded
    from server.engine.market_truth import SCHEMA, TRUTH_DAILY_KEY, _kv_write, load_market_truth
    stale_v1 = dict(t_latest)
    stale_v1["schema"] = "probiga.market-truth.v1"
    stale_v1["sentiment"] = {"cycle": "EBB", "label": "退潮防守期", "position_cap_pct": 10}
    _kv_write(engine, TRUTH_DAILY_KEY, {"schema": "probiga.market-truth.v1", "by_date": {d_latest: stale_v1}})
    _kv_write(engine, TRUTH_LATEST_KEY, stale_v1)
    upgraded = load_market_truth(engine, trade_date=d_latest, auto_build=True)
    assert upgraded["schema"] == SCHEMA
    assert upgraded["metrics"]["non_st_limit_down_count"] == 0

    # Stale premarket edition with mismatched truth_hash MUST be dropped on rebuild and ignored by load_action_pool
    from server.engine.strategy_four_lanes import ACTION_POOL_KEY, POOL_SCHEMA, load_action_pool
    stale_pm = {
        "schema": POOL_SCHEMA, "status": "READY", "edition": "premarket",
        "trade_date": d_latest, "truth_hash": "old_ebb_v1_hash",
        "sentiment_cycle": "EBB", "action_policy": {"action_level": "LIGHT_TRIAL", "position_cap_pct": 15},
        "lanes": {}, "flat_items": [],
    }
    fresh_pc = {
        "schema": POOL_SCHEMA, "status": "READY", "edition": "post_close",
        "trade_date": d_latest, "truth_hash": upgraded["truth_hash"],
        "sentiment_cycle": upgraded["sentiment"]["cycle"], "action_policy": upgraded["action_policy"],
        "lanes": {}, "flat_items": [],
    }
    _kv_write(
        engine, ACTION_POOL_KEY,
        {"schema": POOL_SCHEMA, "by_date": {d_latest: {**fresh_pc, "editions": {"post_close": fresh_pc, "premarket": stale_pm}}}},
    )
    loaded_auto = load_action_pool(engine, trade_date=d_latest, edition="auto")
    assert loaded_auto["edition"] == "post_close"
    assert loaded_auto["truth_hash"] == upgraded["truth_hash"]
    assert "premarket" not in loaded_auto["available_editions"]


def test_candidate_window_labels_upcoming_active_and_expired():
    from datetime import datetime as _dt
    from server.engine.market_truth import build_candidate_window_labels

    # 1. Post-close selection (12-22 18:18) -> UPCOMING next morning (12-23)
    w_fast = build_candidate_window_labels(
        edition="post_close",
        lane="short_term",
        observed_at="2026-12-22 18:18:05",
        close_trade_date="2026-12-22",
        applicable_trade_date="2026-12-23",
        now=_dt(2026, 12, 22, 20, 0, 0),
    )
    assert w_fast["selected_window_label"] == "12-22 18:18 盘后选出"
    assert w_fast["watch_status"] == "UPCOMING"
    assert "明早 12-23 09:26 竞价观察" in w_fast["watch_window_label"]

    w_swing = build_candidate_window_labels(
        edition="post_close",
        lane="swing",
        observed_at="2026-12-22 18:18:05",
        close_trade_date="2026-12-22",
        applicable_trade_date="2026-12-23",
        now=_dt(2026, 12, 22, 20, 0, 0),
    )
    assert w_swing["watch_status"] == "UPCOMING"
    assert "盘中回踩低吸观察" in w_swing["watch_window_label"]

    # 2. Premarket refresh & added catalyst -> ACTIVE_TODAY before 15:00 on 12-23
    w_pm = build_candidate_window_labels(
        edition="premarket",
        lane="mainline",
        data_cutoff_at="2026-12-23 08:30:00",
        close_trade_date="2026-12-22",
        applicable_trade_date="2026-12-23",
        premarket_adjustment="ADDED_CATALYST",
        now=_dt(2026, 12, 23, 9, 20, 0),
    )
    assert w_pm["selected_window_label"] == "12-23 08:30 盘前增补"
    assert w_pm["watch_status"] == "ACTIVE_TODAY"
    assert "今日 12-23 盘中观察" in w_pm["watch_window_label"]

    # 3. Auction confirmed & EXPIRED_REVIEW after 15:00 close on applicable_trade_date
    w_exp = build_candidate_window_labels(
        edition="post_close",
        stage="AUCTION_CONFIRMED",
        lane="short_term",
        auction_confirmed_at="2026-12-23 09:26:10",
        close_trade_date="2026-12-22",
        applicable_trade_date="2026-12-23",
        now=_dt(2026, 12, 23, 15, 5, 0),
    )
    assert w_exp["selected_window_label"] == "12-23 09:26 竞价确认"
    assert w_exp["watch_status"] == "EXPIRED_REVIEW"
    assert "已过观察期" in w_exp["watch_window_label"]


def test_candidate_pool_black_swan_and_new_pick_badges_and_wecom_dedupe(monkeypatch):
    from datetime import datetime as _dt
    from biz.intraday_alert import core as alert_core
    from server.engine.market_truth import _kv_write, enrich_candidates_live_news_and_badges
    from server.engine.strategy_four_lanes import ACTION_POOL_KEY, POOL_SCHEMA

    engine, days = _sqlite_market_db()
    with engine.begin() as conn:
        conn.exec_driver_sql(
            "CREATE TABLE st_intraday_alert_state ("
            "trade_date TEXT, event_key TEXT, cycle INT, event_type TEXT, "
            "subject_code TEXT, subject_name TEXT, direction TEXT, state TEXT, "
            "severity INT, hit_count INT, miss_count INT, first_seen_at TEXT, "
            "last_seen_at TEXT, last_sent_state TEXT, last_sent_at TEXT, "
            "cooldown_until TEXT, evidence_hash TEXT, evidence_json TEXT, updated_at TEXT, "
            "PRIMARY KEY (trade_date, event_key))"
        )

    fake_news = {
        "600101": [
            {"direction": "RISK", "title": "某核心算力股突发收到证监会立案调查及业绩大幅预亏黑天鹅警示公告", "publish_time": "2026-12-23 10:15", "source": "快讯", "labels": ["立案"]},
        ],
        "600102": [
            {"direction": "CATALYST", "title": "签下百亿人工智能算力集群重大合作订单", "publish_time": "2026-12-23 10:12", "source": "快讯", "labels": ["订单"]},
        ],
    }
    monkeypatch.setattr("server.common.holding_t0_alert.load_holding_live_news", lambda eng, holders, trade_date="": fake_news)

    # 1. API item enrichment: black swan badge + catalyst badge + premarket new-pick badge
    items = [
        {"stock_code": "600101", "stock_name": "风险示例", "lane": "short_term", "lane_name": "短线", "premarket_adjustment": "UNCHANGED"},
        {"stock_code": "600102", "stock_name": "催化新票", "lane": "mainline", "lane_name": "主线", "premarket_adjustment": "ADDED_CATALYST", "premarket_reasons": ["隔夜百亿订单催化"]},
    ]
    enrich_candidates_live_news_and_badges(engine, items, trade_date="2026-12-23")
    assert items[0]["news_alert_direction"] == "RISK"
    assert "突发利空黑天鹅" in items[0]["news_alert_badge"]
    assert items[0]["is_intraday_new"] is False
    assert items[1]["news_alert_direction"] == "CATALYST"
    assert "突发利好" in items[1]["news_alert_badge"]
    assert items[1]["is_intraday_new"] is True and items[1]["new_badge_label"] == "🆕 盘前新增"

    # 2. Intraday scan triggers WeCom once, strict varchar(24), repeat scan sends 0
    pool_doc = {
        "schema": POOL_SCHEMA, "status": "READY", "edition": "premarket",
        "trade_date": "2026-12-22", "flat_items": items, "lanes": {},
    }
    _kv_write(engine, ACTION_POOL_KEY, {"schema": POOL_SCHEMA, "by_date": {"2026-12-22": {**pool_doc, "editions": {"premarket": pool_doc}}}})

    def _strict_sqlite_upsert(conn, td, st):
        import json as _json
        assert len(str(st.get("state") or "")) <= 24
        assert st.get("last_sent_state") is None or len(str(st.get("last_sent_state"))) <= 24
        conn.execute(
            text(
                "INSERT INTO st_intraday_alert_state "
                "(trade_date, event_key, cycle, event_type, subject_code, subject_name, direction, state, severity, hit_count, miss_count, first_seen_at, last_seen_at, last_sent_state, last_sent_at, cooldown_until, evidence_hash, evidence_json, updated_at) "
                "VALUES (:td,:ek,:cy,:et,:sc,:sn,:dr,:st,:sv,:hc,:mc,:fs,:ls,:lss,:lsa,:cd,'h',:ev,:up) "
                "ON CONFLICT(trade_date, event_key) DO UPDATE SET state=excluded.state, last_sent_state=excluded.last_sent_state, updated_at=excluded.updated_at"
            ),
            {
                "td": str(td), "ek": st["event_key"], "cy": 1, "et": st["event_type"],
                "sc": st["subject_code"], "sn": st["subject_name"], "dr": st["direction"],
                "st": str(st["state"])[:24], "sv": int(st["severity"]), "hc": int(st["hit_count"]), "mc": 0,
                "fs": str(st["first_seen_at"]), "ls": str(st["last_seen_at"]),
                "lss": str(st["last_sent_state"])[:24] if st.get("last_sent_state") else None,
                "lsa": str(st["last_sent_at"]) if st.get("last_sent_at") else None,
                "cd": str(st["cooldown_until"]) if st.get("cooldown_until") else None,
                "ev": _json.dumps(st.get("evidence") or {}, ensure_ascii=False), "up": str(st["updated_at"]),
            },
        )

    monkeypatch.setattr(alert_core, "_upsert_state", _strict_sqlite_upsert)
    pushed: list[str] = []
    t_now = _dt(2026, 12, 23, 10, 16, 0)
    r1 = alert_core.scan_candidate_pool_live_alerts(
        engine, mode="live", now=t_now,
        delivery_fn=lambda wh, body, **kw: pushed.append(body),
        webhook_getter=lambda *_a, **_k: "https://example.invalid/hook",
    )
    r2 = alert_core.scan_candidate_pool_live_alerts(
        engine, mode="live", now=t_now,
        delivery_fn=lambda wh, body, **kw: pushed.append(body),
        webhook_getter=lambda *_a, **_k: "https://example.invalid/hook",
    )
    assert r1["delivered"] == 3 and len(pushed) == 1
    assert "突发利空黑天鹅" in pushed[0] and "突发利好" in pushed[0] and "盘前新增" in pushed[0]
    assert "今日票池候选" in pushed[0]
    assert r2["delivered"] == 0 and len(pushed) == 1


def test_structured_event_classification_and_digestion():
    ml = [{"concept_code": "BK_AI", "name": "算力芯片", "stage": "FERMENT", "change_pct": 4.2, "cum_3d_pct": 10.5, "leaders": [{"stock_code": "000001", "stock_name": "龙头科技", "change_pct": 10.0}]}]
    ev = classify_event_item(
        title="央行重磅政策扶持算力芯片产业发展",
        published_at="2026-12-20 08:30:00",
        mainlines=ml,
        holding_codes={"000001": "龙头科技"},
    )
    assert ev["priority"] == "P0_CRITICAL"
    assert ev["direction"] == "BULLISH"
    assert ev["digestion"] == "PRICED_IN"
    assert "算力芯片" in ev["matched_mainlines"]
    assert ev["hits_holding"] is True
    assert "龙头科技" in ev["market_reaction"]

    # Routine ETF premium suspension must NOT trigger P0 noise
    etf_ev = classify_event_item(
        title="纳指ETF汇添富：将于12月21日开市起至当日10:30停牌",
        content="常规溢价风险提示停牌",
        published_at="2026-12-20 08:30:00",
    )
    assert etf_ev["priority"] != "P0_CRITICAL"


def test_four_lanes_auction_handoffs_and_battle_chain_delivery(monkeypatch):
    monkeypatch.setenv("PROBIGA_DISABLE_LOCAL_AGY", "1")
    monkeypatch.setattr("server.engine.ai_copilot.generate_local_llm_text", lambda *a, **k: (None, "disabled"))
    monkeypatch.setattr("server.common.gemini_api.is_gemini_configured", lambda: False)
    monkeypatch.setattr("server.engine.ai_copilot._resolve_deepseek_creds", lambda: ("", ""))
    engine, days = _sqlite_market_db()
    target_d = days[25].isoformat()

    # 1. Build unified Market Truth + 4-lane pool + auction confirmation
    truth = build_market_truth_snapshot(engine, trade_date=target_d, persist=True, force=True)
    assert truth["status"] == "READY"
    assert len(truth["mainlines"]) >= 1
    pool = build_four_lane_pool(engine, truth, persist=True, force=True)
    assert pool["status"] == "READY"
    assert pool["total_candidates"] >= 1

    # Auction gate marks >=+4% / limit-up & <-3.5% opens as INVALIDATED, valid open [-3.5%, +4%) as EXECUTABLE
    confirmed = confirm_auction_pool(
        engine,
        pool,
        quotes_by_code={
            "000001": {"open": 12.10, "pre_close": 11.00, "change_pct": 10.0},
            "000002": {"open": 19.00, "pre_close": 20.00, "change_pct": -5.0},
            "000003": {"open": 30.60, "pre_close": 30.00, "change_pct": 2.0},
            "000004": {"open": 15.30, "pre_close": 15.00, "change_pct": 2.0},
        },
        persist=True,
    )
    assert confirmed["stage"] == "AUCTION_CONFIRMED"
    statuses = {it["stock_code"]: (it["auction_status"], it.get("auction_reason_code")) for items in confirmed["lanes"].values() for it in items}
    if "000001" in statuses:
        assert statuses["000001"][0] == "INVALIDATED"
    if "000002" in statuses:
        assert statuses["000002"][0] == "INVALIDATED"
    if "000003" in statuses:
        assert statuses["000003"][0] == "EXECUTABLE"

    # 2. Holding handoffs + anti-bagholding redline + short-term next-day cash-in
    handoffs = evaluate_holding_handoffs(
        [
            {"stock_code": "000001", "stock_name": "龙头科技", "lane": "short_term", "close": 12.0, "ma5": 11.2, "ma10": 10.5, "ma20": 10.0, "pnl_pct": 6.0, "mainline_name": "算力芯片"},
            {"stock_code": "000009", "stock_name": "破位反例", "lane": "short_term", "close": 9.0, "ma5": 9.8, "ma10": 10.0, "ma20": 10.2, "pnl_pct": -6.5},
            {"stock_code": "000008", "stock_name": "次日不及预期", "lane": "short_term", "close": 10.1, "ma5": 10.4, "ma10": 9.9, "ma20": 9.5, "pnl_pct": 0.5, "change_pct": -1.2},
        ],
        {"mainlines": [{"name": "算力芯片", "stage": "FERMENT"}]},
    )
    by_c = {h["stock_code"]: h["to_lane"] for h in handoffs}
    assert by_c["000001"] == "main_wave"
    assert by_c["000009"] == "EXIT_STOP"
    assert by_c["000008"] == "EXIT_CASH_IN"

    # 3. Dual-metric scorecard (ALL vs FILLABLE)
    sc = compute_four_lane_scorecard(engine, as_of_date=days[-1].isoformat(), persist=True)
    assert sc["pool_days_recorded"] == 1
    assert "short_term" in sc["lanes"] and "swing" in sc["lanes"]

    # 4. Converged WeCom delivery & shared hash with Web bundle
    sent: list[dict] = []
    monkeypatch.setattr("server.common.battle_chain_delivery.get_wecom_webhook", lambda kind="default", required=False: f"https://example.invalid/{kind}")
    monkeypatch.setattr(
        "server.common.battle_chain_delivery.deliver_markdown",
        lambda wh, msg, **kw: (sent.append({"channel": kw["webhook_kind"], "kind": kw["delivery_kind"], "msg": msg}) or SimpleNamespace(delivery_id="bc-1", idempotent_replay=False, success=True)),
    )
    dispatched = dispatch_battle_chain(engine, "review", trade_date=target_d, push=True)
    assert dispatched["status"] == "OK"
    assert dispatched["delivery"]["status"] == "DELIVERED"
    assert sent[0]["channel"] == "briefing"

    web_bundle = load_unified_battle_bundle(engine, trade_date=target_d)
    assert web_bundle["truth_hash"] == dispatched["truth_hash"]
    assert web_bundle["content_sha256"] == dispatched["content_sha256"]

    # Intraday with no P0/handoff/no-trade does not spam WeCom
    quiet = render_battle_chain_markdown(
        "intraday",
        market_truth={"trade_date": target_d, "sentiment": {"cycle": "START", "label": "启动"}, "no_trade_gate": {"light": "GREEN", "no_trade": False}, "metrics": {}, "mainlines": []},
        event_stream={"events": []},
    )
    assert quiet["should_push"] is False


def test_market_truth_api_route(monkeypatch):
    from server.api.routers import strategy_center as sc_router

    engine, days = _sqlite_market_db()
    target_d = days[25].isoformat()
    monkeypatch.setattr(sc_router, "get_engine", lambda: engine)
    app = FastAPI()
    app.include_router(sc_router.router, prefix="/api")
    client = TestClient(app)
    resp = client.get(f"/api/strategy-center/market-truth?trade_date={target_d}")
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "READY"
    assert body["trade_date"] == target_d
    assert "market_truth" in body and "action_pool" in body and "scorecard" in body


def test_battle_chain_schedule_calendar_guard():
    from tools.run_battle_chain import should_skip_scheduled_run

    engine, _ = _sqlite_market_db()
    # Sunday (2026-12-20) -> skipped for daily windows & weekly
    assert should_skip_scheduled_run(engine, "auction", today=date(2026, 12, 20)) is not None
    assert should_skip_scheduled_run(engine, "weekly", today=date(2026, 12, 20)) is not None
    # Monday (2026-11-02 is in calendar) -> daily runs, weekly skips
    assert should_skip_scheduled_run(engine, "auction", today=date(2026, 11, 2)) is None
    assert should_skip_scheduled_run(engine, "weekly", today=date(2026, 11, 2)) is not None
    # Friday (2026-11-06 is in calendar) -> weekly runs
    assert should_skip_scheduled_run(engine, "weekly", today=date(2026, 11, 6)) is None
