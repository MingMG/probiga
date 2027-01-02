# -*- coding: utf-8 -*-
"""Regression tests for the unified MarketTruth -> FourLanes recommendation chain."""
from __future__ import annotations

from datetime import date, datetime, timedelta
from decimal import Decimal

import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.pool import StaticPool

from server.engine.verified_strategy import SELECTION_RULE_VERSION
from biz.analysis.premarket_recommend_refresh import (
    find_missed_recent_recommend_dates,
    refresh_premarket_recommend_pool,
)
from server.api.scheduler_runtime import (
    _build_history_validation_evidence,
    _release_history_evidence_valid,
)
from server.common.battle_chain_delivery import dispatch_battle_chain
from server.engine.gj_live_broker import (
    UNIFIED_SIGNAL_AUTO_ORDER_FROZEN,
    _kv_get,
    _kv_set,
    scan_live_triggers,
)
from server.engine.market_truth import (
    evaluate_recommend_action_policy,
    price_limit_threshold_pct,
)
from server.engine.solo_cockpit import _db_cache_read, _db_cache_write
from server.engine.strategy_four_lanes import (
    LANE_ORDER,
    build_four_lane_pool,
    load_action_pool,
    score_four_lanes_frame,
)


def _sqlite_db():
    engine = create_engine(
        "sqlite:///:memory:",
        future=True,
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    with engine.begin() as conn:
        conn.execute(text("""
            CREATE TABLE st_strategy_center_config (
                strategy_key VARCHAR(64) PRIMARY KEY,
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
        conn.execute(text("CREATE TABLE sm_stock_capital_flow_daily (stock_code VARCHAR(16), trade_date DATE, main_net_inflow REAL)"))
        conn.execute(text("CREATE TABLE sm_concept_east_kline (index_code VARCHAR(32), trade_date DATE, k_type INT, change_pct REAL, amount REAL, close REAL)"))
        conn.execute(text("CREATE TABLE si_concept_code_east (concept_code VARCHAR(32) PRIMARY KEY, name VARCHAR(64))"))
        conn.execute(text("CREATE TABLE sm_concept_capital_flow_east (days_type INT, index_code VARCHAR(32), index_name VARCHAR(64), main_net_inflow REAL, snapshot_at DATETIME)"))
        conn.execute(text("CREATE TABLE si_concept_constituent_east (concept_code VARCHAR(32), stock_code VARCHAR(16), short_name VARCHAR(64))"))
        conn.execute(text("CREATE TABLE st_quant_review_digest (review_date DATE PRIMARY KEY, market_structure_json TEXT)"))
        conn.execute(text("CREATE TABLE st_news_flash (title TEXT, content TEXT, publish_time DATETIME, level VARCHAR(8), stocks TEXT)"))
        conn.execute(text("CREATE TABLE si_notice_eastmoney (stock_code VARCHAR(16), title TEXT, notice_date DATE, source_time DATETIME, received_at DATETIME, etl_sync_at DATETIME)"))
        conn.execute(text("CREATE TABLE st_recommended_run_history (id INTEGER PRIMARY KEY, trade_date DATE, status VARCHAR(32))"))
    return engine


def test_board_versioned_price_limit_thresholds():
    assert price_limit_threshold_pct("600519", "贵州茅台", trade_date="2026-12-18") == 9.7
    assert price_limit_threshold_pct("600001", "*ST风险", trade_date="2026-12-18") == 4.8
    assert price_limit_threshold_pct("300750", "宁德时代", trade_date="2026-12-18") == 19.5
    assert price_limit_threshold_pct("300750", "宁德时代", trade_date="2020-08-20") == 9.7
    assert price_limit_threshold_pct("688981", "中芯国际", trade_date="2026-12-18") == 19.5
    assert price_limit_threshold_pct("832566", "北交测试", trade_date="2026-12-18") == 29.5


def test_defensive_day_emits_top8_light_trial_and_extreme_watch_only():
    # Single-day weak breadth (like 2026-12-18: breadth 29.24%) -> LIGHT_TRIAL (15%/5%), NEVER 0 picks!
    pol_def = evaluate_recommend_action_policy(
        {"total_count": 5578, "up_coverage_pct": 29.24, "return_median_pct": -0.82, "limit_up_count": 48, "limit_down_count": 14, "total_amount_yi": 15200.0},
        sentiment={"cycle": "EBB", "label": "退潮防守期", "position_cap_pct": 10},
    )
    assert pol_def["action_level"] == "LIGHT_TRIAL"
    assert pol_def["position_cap_pct"] == 15
    assert pol_def["single_stock_cap_pct"] == 5

    # Multi-day extreme crash -> WATCH_ONLY (0%), still outputs Top-8 for observation
    pol_ext = evaluate_recommend_action_policy(
        {"total_count": 5578, "up_coverage_pct": 8.0, "return_median_pct": -3.6, "limit_up_count": 8, "limit_down_count": 95, "total_amount_yi": 9000.0},
        recent_metrics=[{"up_coverage_pct": 12.0, "return_median_pct": -2.8, "limit_up_count": 10, "limit_down_count": 70, "total_amount_yi": 12000.0}],
    )
    assert pol_ext["action_level"] == "WATCH_ONLY"
    assert pol_ext["position_cap_pct"] == 0

    # Icepoint first repair -> TRIAL_REPAIR (25% without mainline / 30% with mainline)
    pol_rep = evaluate_recommend_action_policy(
        {"total_count": 5578, "up_coverage_pct": 52.0, "return_median_pct": 0.4, "limit_up_count": 55, "limit_down_count": 6, "total_amount_yi": 16000.0},
        recent_metrics=[{"up_coverage_pct": 22.0, "return_median_pct": -1.5, "limit_up_count": 30, "limit_down_count": 35, "total_amount_yi": 14000.0}],
    )
    assert pol_rep["action_level"] == "TRIAL_REPAIR"
    assert pol_rep["position_cap_pct"] == 25
    pol_rep_ml = evaluate_recommend_action_policy(
        {"total_count": 5578, "up_coverage_pct": 52.0, "return_median_pct": 0.4, "limit_up_count": 55, "limit_down_count": 6, "total_amount_yi": 16000.0},
        recent_metrics=[{"up_coverage_pct": 22.0, "return_median_pct": -1.5, "limit_up_count": 30, "limit_down_count": 35, "total_amount_yi": 14000.0}],
        mainlines=[{"name": "算力", "stage": "START"}],
    )
    assert pol_rep_ml["action_level"] == "TRIAL_REPAIR"
    assert pol_rep_ml["position_cap_pct"] == 30

    # 12 liquid stocks across normal/defensive -> 8 deduplicated picks across all 4 lanes with structural RR
    rows = []
    for i in range(1, 13):
        rows.append({
            "stock_code": f"6000{i:02d}",
            "short_name": f"标的{i}",
            "industry": "科技",
            "open": 10.0, "high": 10.4, "low": 9.9, "close": 10.2,
            "change_pct": 1.8 if i % 2 else -0.5,
            "amount": float(250_000_000 + i * 20_000_000),
            "turnover_ratio": 4.2,
            "ma5": 10.0, "ma10": 9.8, "ma20": 9.5, "ma60": 9.1,
            "amount_ma5": 200_000_000.0, "amount_ma20": 180_000_000.0,
            "pct_5": 3.5, "volatility_20": 2.4,
            "high_20": 10.5, "high_60": 10.8, "low_20": 9.3,
            "main_net_inflow": float(15_000_000 + i * 2_000_000),
            "flow_5d": float(40_000_000 + i * 3_000_000),
            "flow_20d": float(80_000_000 + i * 5_000_000),
            "zt_5d": 1.0 if i <= 3 else 0.0,
        })
    # Market-First: NO rigid 2+2+2+2 quota! Dormant lanes output 0; picks bounded 0..8 with structural RR & PRE_AUCTION_WATCH
    pol_def["active_styles"] = ["swing"]
    pol_def["dormant_styles"] = ["short_term", "main_wave", "mainline"]
    res = score_four_lanes_frame(pd.DataFrame(rows), action_policy=pol_def, trade_date="2026-12-18", top_n=8)
    assert 1 <= len(res["flat_items"]) <= 8
    assert len(res["lanes"]["mainline"]) == 0  # Dormant & unbound mainline emits 0 picks (no padding!)
    assert len(res["lanes"]["main_wave"]) == 0  # Dormant main_wave emits 0 picks!
    assert all(
        it["action_level"] == "LIGHT_TRIAL"
        and it["stage"] == "PRE_AUCTION_WATCH"
        and it["stop_loss_price"] < it["close"]
        and it["risk_reward_ratio"] > 0
        for it in res["flat_items"]
    )

    # Hard quality floor: if threshold is unreachable, returns 0 picks (宁缺毋滥)
    res_strict = score_four_lanes_frame(pd.DataFrame(rows), action_policy=pol_def, trade_date="2026-12-18", top_n=8, min_quality_score=99.5)
    assert len(res_strict["flat_items"]) == 0


def test_premarket_refresh_zero_lookahead_and_dual_editions(monkeypatch):
    engine = _sqlite_db()
    prev_d = "2026-12-18"
    exec_d = "2026-12-21"
    with engine.begin() as conn:
        conn.execute(text("INSERT INTO si_trade_calendar VALUES (:d, 1)"), {"d": prev_d})
        conn.execute(text("INSERT INTO si_trade_calendar VALUES (:d, 1)"), {"d": exec_d})
        # Pre-08:30 critical notice on 600001 -> MUST exclude
        conn.execute(text("""
            INSERT INTO si_notice_eastmoney (stock_code, title, notice_date, source_time)
            VALUES ('600001', '关于收到证监会立案调查通知书的公告', :d, '2026-12-21 07:45:00')
        """), {"d": exec_d})
        # Post-08:30 critical notice on 600002 -> MUST NOT leak into 08:30 edition!
        conn.execute(text("""
            INSERT INTO si_notice_eastmoney (stock_code, title, notice_date, source_time)
            VALUES ('600002', '关于收到证监会立案调查通知书的公告', :d, '2026-12-21 09:05:00')
        """), {"d": exec_d})
        # Pre-08:30 positive flash on 600003 -> BOOSTED
        conn.execute(text("""
            INSERT INTO st_news_flash (title, content, publish_time, level, stocks)
            VALUES ('标的3签订重大合同中标50亿元', '重大利好', '2026-12-21 08:15:00', 'A', '600003')
        """))

    # Seed post_close pool in _daily_action_pool
    from server.engine.market_truth import _kv_write
    from server.engine.strategy_four_lanes import ACTION_POOL_KEY, POOL_SCHEMA

    items = [
        {"lane": "short_term", "lane_name": "短线", "stock_code": "600001", "stock_name": "标的1", "score": 85.0, "close": 10.0, "change_pct": 1.0, "amount_yi": 5.0, "net_inflow_yi": 0.5, "role": "短线", "entry_rule": "低吸", "hold_rule": "1-3日", "exit_rule": "止损", "no_chase_price": 10.7, "hard_stop_price": 9.5, "stop_loss_price": 9.5, "risk_reward_ratio": 2.0, "action_level": "LIGHT_TRIAL", "action_label": "轻仓试错（防守）", "position_cap_pct": 15, "single_stock_cap_pct": 5, "watch_only": False},
        {"lane": "swing", "lane_name": "波段", "stock_code": "600002", "stock_name": "标的2", "score": 82.0, "close": 20.0, "change_pct": 0.5, "amount_yi": 6.0, "net_inflow_yi": 0.4, "role": "波段", "entry_rule": "回踩", "hold_rule": "3-10日", "exit_rule": "止损", "no_chase_price": 21.4, "hard_stop_price": 19.0, "stop_loss_price": 19.0, "risk_reward_ratio": 2.2, "action_level": "LIGHT_TRIAL", "action_label": "轻仓试错（防守）", "position_cap_pct": 15, "single_stock_cap_pct": 5, "watch_only": False},
        {"lane": "main_wave", "lane_name": "主升浪", "stock_code": "600003", "stock_name": "标的3", "score": 80.0, "close": 30.0, "change_pct": 2.0, "amount_yi": 8.0, "net_inflow_yi": 0.8, "role": "主升", "entry_rule": "突破", "hold_rule": "5-20日", "exit_rule": "止损", "no_chase_price": 32.1, "hard_stop_price": 28.0, "stop_loss_price": 28.0, "risk_reward_ratio": 2.5, "action_level": "LIGHT_TRIAL", "action_label": "轻仓试错（防守）", "position_cap_pct": 15, "single_stock_cap_pct": 5, "watch_only": False},
    ]
    from server.engine.verified_strategy import VERIFIED_STRATEGY_VERSION
    post_close = {
        "schema": POOL_SCHEMA, "status": "READY", "edition": "post_close",
        "verified_strategy_version": VERIFIED_STRATEGY_VERSION,
        "selection_rule_version": SELECTION_RULE_VERSION,
        "trade_date": prev_d, "data_cutoff_at": f"{prev_d} 15:00:00",
        "action_policy": {"action_level": "LIGHT_TRIAL", "action_label": "轻仓试错（防守）", "position_cap_pct": 15, "single_stock_cap_pct": 5},
        "lanes": {"short_term": [items[0]], "swing": [items[1]], "main_wave": [items[2]], "mainline": []},
        "flat_items": items, "total_candidates": 3,
    }
    _kv_write(engine, ACTION_POOL_KEY, {"schema": POOL_SCHEMA, "by_date": {prev_d: {**post_close, "editions": {"post_close": post_close}}}})

    from datetime import datetime as _dt
    monkeypatch.setattr("biz.analysis.premarket_recommend_refresh._now_shanghai", lambda: _dt(2026, 12, 21, 8, 30, 0))
    monkeypatch.setattr("server.engine.solo_risk_guard.evaluate_external_market_gate", lambda conn: {"label": "外盘平稳", "anti_nuclear": False, "items": []})
    res = refresh_premarket_recommend_pool(engine, execution_date=exec_d, cutoff_time="08:30:00", persist=True)
    assert res["status"] == "OK"
    assert res["data_cutoff_at"] == "2026-12-21 08:30:00"
    kept_codes = [x["stock_code"] for x in res["items"]]
    removed_codes = [x["stock_code"] for x in res["removed_items"]]
    assert "600001" in removed_codes  # pre-08:30 critical notice excluded
    assert "600002" in kept_codes     # post-08:30 notice did NOT leak!
    # Unverified overnight news flash no longer mutates scores (frozen verified rules)
    assert next(x for x in res["items"] if x["stock_code"] == "600003")["premarket_adjustment"] == "UNCHANGED"

    # Both editions coexist cleanly inside _daily_action_pool
    pc_loaded = load_action_pool(engine, trade_date=prev_d, edition="post_close")
    pm_loaded = load_action_pool(engine, trade_date=prev_d, edition="premarket")
    assert pc_loaded["total_candidates"] == 3
    assert pm_loaded["total_candidates"] == 2
    assert pm_loaded["data_cutoff_at"] == "2026-12-21 08:30:00"


def test_analysis_fast_deploy_decoupling_by_code_fingerprint(monkeypatch):
    from server.api import scheduler_runtime as sr

    old_sha = "a" * 40
    new_sha = "b" * 40
    monkeypatch.setattr(sr, "_scheduler_build_commit_sha", lambda: old_sha)
    monkeypatch.setattr(sr, "runtime_contract_build_sha", lambda **kw: "d" * 40)
    row = {
        "id": 12,
        "task_name": "盘后快速分析",
        "task_type": "analysis_fast",
        "script_args": "--top-n 8 --min-score 62 --json",
        "_scheduler_target_trade_date": "2026-12-18",
        "_release_expected_target_available": True,
        "_release_expected_target_date": "2026-12-18",
        "_release_terminal_run_uid": "c" * 32,
        "_release_terminal_status": "success",
        "_release_terminal_exit_code": 0,
        "_release_terminal_build_sha": old_sha,
    }
    ev_line = _build_history_validation_evidence(
        row,
        run_uid="c" * 32,
        machine_output='{"status":"ok","trade_date":"2026-12-18"}',
        status="success",
        exit_code=0,
        started_at=datetime(2026, 12, 18, 22, 20, 0),
        validation_message="ok",
    )
    row["_release_terminal_output"] = '{"status":"ok","trade_date":"2026-12-18"}\n' + ev_line
    # Unrelated repo deploy (new_sha != old_sha) MUST reuse valid analysis_fast run
    assert _release_history_evidence_valid(row, new_sha) is True
    # Changing --top-n invalidates fingerprint and triggers recompute
    row_changed = {**row, "script_args": "--top-n 10 --min-score 62 --json"}
    assert _release_history_evidence_valid(row_changed, new_sha) is False


def test_solo_cockpit_decimal_db_cache_roundtrip():
    engine = _sqlite_db()
    payload = {
        "status": "ok",
        "trade_date": "2026-12-18",
        "market": {"total_amount_yi": Decimal("15234.50"), "as_of": date(2026, 12, 18)},
    }
    _db_cache_write(engine, "__LATEST__", payload)
    hit_latest = _db_cache_read(engine, "__LATEST__")
    hit_dated = _db_cache_read(engine, "2026-12-18")
    assert hit_latest is not None and hit_latest[1]["market"]["total_amount_yi"] == 15234.5
    assert hit_dated is not None and hit_dated[1]["trade_date"] == "2026-12-18"


def test_gj_live_broker_never_generates_buy_triggers_from_unified_signals(monkeypatch):
    assert UNIFIED_SIGNAL_AUTO_ORDER_FROZEN is True
    engine = _sqlite_db()
    with engine.begin() as conn:
        _kv_set(conn, "_gj_qmt_config", {"live_switch_enabled": True, "execution_mode": "SEMI_AUTO", "hard_stop_loss_pct": 5.0})
        _kv_set(conn, "_gj_qmt_account", {"cash": 50000.0, "total_asset": 100000.0, "positions": []})

    fake_cockpit = {
        "holdings_guard": {"items": []},
        "playbooks": {
            "dragons": [{"stock_code": "600335", "stock_name": "国机汽车", "close": 5.6, "auction_light": {"code": "GREEN"}, "atr_sizing": {"rec_pos_pct": 5.0}}],
            "pullbacks": [{"stock_code": "002648", "stock_name": "卫星化学", "close": 26.1, "auction_light": {"code": "GREEN"}, "atr_sizing": {"rec_pos_pct": 5.0}}],
        },
    }
    monkeypatch.setattr("server.engine.solo_cockpit.build_solo_cockpit", lambda eng: fake_cockpit)
    res = scan_live_triggers(engine, notify_wecom=False)
    assert res["newly_created_count"] == 0
    assert res["pending_count"] == 0


def test_find_missed_recent_recommend_dates():
    engine = _sqlite_db()
    with engine.begin() as conn:
        for d in ("2026-12-16", "2026-12-17", "2026-12-18"):
            conn.execute(text("INSERT INTO si_trade_calendar VALUES (:d, 1)"), {"d": d})
            for i in range(5):
                conn.execute(text("INSERT INTO sm_stock_kline VALUES (:c, :d, 1, 0, 10, 10, 10, 10, 10, 0, 100, 1e8)"), {"c": f"60000{i}", "d": d})
        conn.execute(text("INSERT INTO st_recommended_run_history VALUES (1, '2026-12-16', 'done')"))
        conn.execute(text("INSERT INTO st_recommended_run_history VALUES (2, '2026-12-18', 'done')"))
    missed = find_missed_recent_recommend_dates(engine, as_of_date="2026-12-18", lookback_sessions=5, min_kline_rows=3)
    assert missed == ["2026-12-17"]


def test_premarket_dynamic_catalyst_addition_zero_lookahead(monkeypatch):
    """Verified 08:30 premarket: adds overseas+3d-industry resonance (strictly <=08:30) and never injects random news-flash stocks."""
    from server.engine.market_truth import _kv_write
    from server.engine.strategy_four_lanes import ACTION_POOL_KEY, POOL_SCHEMA
    from server.engine.verified_strategy import VERIFIED_STRATEGY_VERSION

    engine = _sqlite_db()
    prev_d = "2026-12-18"
    exec_d = "2026-12-21"
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE st_external_market_context (id INTEGER PRIMARY KEY, symbol VARCHAR(64), display_name VARCHAR(64), price REAL, change_pct REAL, market_time DATETIME, captured_at DATETIME, availability VARCHAR(32))"))
        conn.execute(text("INSERT INTO si_trade_calendar VALUES (:d, 1)"), {"d": prev_d})
        conn.execute(text("INSERT INTO si_trade_calendar VALUES (:d, 1)"), {"d": exec_d})
        # Random news flash on 600888 -> MUST NOT inject unverified news-flash stocks
        conn.execute(text("INSERT INTO st_news_flash (title, content, publish_time, level, stocks) VALUES ('随机快讯利好', '重磅利好', '2026-12-21 08:10:00', 'A', '600888')"))
        # Pre-08:30 overseas semiconductor surge (+3.2%) -> qualifies resonance for 电子!
        conn.execute(text("INSERT INTO st_external_market_context VALUES (1, 'us_semiconductor', '美股半导体ETF', 260.0, 3.2, '2026-12-21 05:00:00', '2026-12-21 08:15:00', 'available')"))
        # Post-08:30 overseas oil surge (+4.5%) -> MUST NOT leak into 08:30 edition!
        conn.execute(text("INSERT INTO st_external_market_context VALUES (2, 'wti_oil', 'WTI原油', 82.0, 4.5, '2026-12-21 08:40:00', '2026-12-21 08:45:00', 'available')"))

    plan_ctx = {
        "status": "READY",
        "trade_date": prev_d,
        "market": {"crash_lock": False},
        "reasons": [],
        "resonance_bench": {
            "industries_3d": {"电子": 3.5, "石油石化": 4.0},
            "rows": [
                {"stock_code": "600701", "stock_name": "共振电子", "industry": "电子", "strategy_key": "resonance", "close": 15.4, "change_pct": 2.6, "amount": 3.2e8, "amount_yi": 3.2, "main_net_inflow": 3.5e7, "net_inflow_yi": 0.35, "cf5_yi": 1.1, "cf5_ratio": 3.2, "cf5_ratio_pct": 3.2, "ret10_prev": 2.0, "vol20": 2.2},
                {"stock_code": "600999", "stock_name": "盘后泄漏石油", "industry": "石油石化", "strategy_key": "resonance", "close": 12.0, "change_pct": 2.0, "amount": 3.5e8, "amount_yi": 3.5, "main_net_inflow": 3.0e7, "net_inflow_yi": 0.30, "cf5_yi": 0.9, "cf5_ratio": 2.8, "cf5_ratio_pct": 2.8, "ret10_prev": 1.5, "vol20": 2.1},
            ],
        },
    }
    post_close = {
        "schema": POOL_SCHEMA, "status": "READY", "edition": "post_close", "stage": "PRE_AUCTION_WATCH",
        "trade_date": prev_d, "data_cutoff_at": f"{prev_d} 15:00:00",
        "verified_strategy_version": VERIFIED_STRATEGY_VERSION,
        "selection_rule_version": SELECTION_RULE_VERSION,
        "verified_plan_context": plan_ctx,
        "action_policy": {"action_level": "WATCH_ONLY", "action_label": "空仓等待", "position_cap_pct": 0, "single_stock_cap_pct": 0},
        "lanes": {k: [] for k in LANE_ORDER}, "flat_items": [], "total_candidates": 0,
    }
    _kv_write(engine, ACTION_POOL_KEY, {"schema": POOL_SCHEMA, "by_date": {prev_d: {**post_close, "editions": {"post_close": post_close}}}})
    from datetime import datetime as _dt
    monkeypatch.setattr("biz.analysis.premarket_recommend_refresh._now_shanghai", lambda: _dt(2026, 12, 21, 8, 30, 0))
    monkeypatch.setattr("server.engine.solo_risk_guard.evaluate_external_market_gate", lambda conn: {"label": "外盘平稳", "anti_nuclear": False, "items": []})

    res = refresh_premarket_recommend_pool(engine, execution_date=exec_d, cutoff_time="08:30:00", persist=True)
    assert res["status"] == "OK"
    codes_out = [x["stock_code"] for x in res["items"]]
    assert "600701" in codes_out
    assert "600999" not in codes_out  # Post-08:30 overseas quote did NOT leak!
    assert "600888" not in codes_out  # Random news-flash stock NOT injected!
    added = next(x for x in res["items"] if x["stock_code"] == "600701")
    assert added["premarket_adjustment"] == "ADDED_RESONANCE"
    assert added["strategy_key"] == "resonance"
    assert added["stage"] == "PRE_AUCTION_WATCH"


def test_playbook_postmortem_intraday_resonance_and_live_ledger():
    from server.common.battle_chain_delivery import (
        build_daily_playbook_and_postmortem,
        build_live_vs_pool_ledger,
        render_battle_chain_markdown,
    )
    from server.engine.market_events import apply_intraday_sector_resonance

    engine = _sqlite_db()
    mt_d1 = {
        "trade_date": "2026-12-17",
        "metrics": {"up_coverage_pct": 60.0, "return_median_pct": 0.6, "limit_up_count": 65, "limit_down_count": 4, "total_amount_yi": 16000.0},
        "sentiment": {"cycle": "START", "label": "启动修复期"},
        "action_policy": {"action_level": "EXECUTABLE", "action_label": "可执行", "position_cap_pct": 60, "single_stock_cap_pct": 15, "active_styles": ["mainline", "short_term"]},
        "style_switch_facts": {"rotation_chaos": False, "huddle_collapse": False},
        "mainlines": [{"name": "算力芯片", "stage": "START"}],
        "no_trade_gate": {"light": "GREEN", "no_trade": False, "headline": "可执行", "position_cap_pct": 60},
    }
    pool_d1 = {"flat_items": [], "lanes": {k: [] for k in LANE_ORDER}, "action_policy": mt_d1["action_policy"]}
    pb1 = build_daily_playbook_and_postmortem(engine, mt_d1, pool_d1, persist=True)
    assert pb1["postmortem"]["status"] == "INITIAL_ESTABLISHED"
    assert len(pb1["scenarios"]) == 3

    mt_d2 = {
        **mt_d1,
        "trade_date": "2026-12-18",
        "metrics": {"up_coverage_pct": 29.2, "return_median_pct": -0.82, "limit_up_count": 48, "limit_down_count": 14, "total_amount_yi": 15000.0},
        "style_switch_facts": {"rotation_chaos": True, "huddle_collapse": False},
        "mainlines": [],
    }
    pb2 = build_daily_playbook_and_postmortem(engine, mt_d2, pool_d1, persist=True)
    assert pb2["postmortem"]["status"] == "VERIFIED"
    assert pb2["postmortem"]["matched_scenario"] == "C"
    assert len(pb2["postmortem"]["slaps"]) >= 1

    # Intraday resonance gate suppresses unresonated noise and pushes resonated sector events
    ev_noise = {"event_id": "e1", "priority": "P0_CRITICAL", "direction_label": "利好", "title": "无资金响应快讯", "hits_holding": False, "matched_mainlines": []}
    ev_res = {"event_id": "e2", "priority": "P1_HIGH", "direction_label": "利好", "title": "算力芯片获重磅政策", "hits_holding": False, "matched_mainlines": ["算力芯片"]}
    checked_noise = apply_intraday_sector_resonance(engine, [ev_noise], mainlines=[])
    assert checked_noise[0]["capital_resonated"] is False
    r_skip = render_battle_chain_markdown("intraday", market_truth=mt_d1, event_stream={"events": checked_noise})
    assert r_skip["should_push"] is False

    checked_res = apply_intraday_sector_resonance(
        engine, [ev_res], mainlines=[{"name": "算力芯片", "change_pct": 2.4, "net_inflow_yi": 15.0, "leaders": [{"stock_code": "688981", "stock_name": "中芯国际"}]}]
    )
    assert checked_res[0]["capital_resonated"] is True
    r_push = render_battle_chain_markdown("intraday", market_truth=mt_d1, event_stream={"events": checked_res})
    assert r_push["should_push"] is True
    assert "资金真认了" in r_push["markdown"] and "中芯国际" in r_push["markdown"]

    # Live vs pool ledger honestly reports INSUFFICIENT_SAMPLE when <5 real trades
    ledger = build_live_vs_pool_ledger(engine, scorecard={"as_of_date": "2026-12-18", "pool_days_recorded": 1, "lanes": {}})
    assert ledger["live_execution"]["status"] == "INSUFFICIENT_SAMPLE"
    assert "样本不足" in ledger["live_execution"]["note"]


def test_volume_price_hard_veto_and_good_tags():
    from server.engine.strategy_four_lanes import confirm_auction_pool

    pol = {
        "action_level": "EXECUTABLE",
        "action_label": "可执行",
        "position_cap_pct": 60,
        "single_stock_cap_pct": 15,
        "is_defensive": False,
        "active_styles": ["short_term", "swing"],
        "dormant_styles": ["main_wave", "mainline"],
        "market_mood_score": 65.0,
    }
    rows = [
        # 600101: Good breakout (volume 1.8x, full body closing at day high, short upper shadow) -> MUST PASS with breakout tag
        {
            "stock_code": "600101", "short_name": "良性突破", "industry": "科技",
            "open": 10.0, "high": 10.62, "low": 9.95, "close": 10.60, "change_pct": 6.0,
            "amount": 3.5e8, "turnover_ratio": 5.0, "ma5": 10.0, "ma10": 9.8, "ma20": 9.5, "ma60": 9.0,
            "amount_ma5": 1.9e8, "amount_ma20": 1.8e8, "amount_ratio_5": 1.84, "pct_5": 5.0,
            "volatility_20": 2.5, "high_20": 10.7, "high_60": 11.0, "low_20": 9.2,
            "main_net_inflow": 6e7, "flow_5d": 1.2e8, "flow_20d": 2e8, "zt_5d": 1.0,
        },
        # 600102: Bad high-volume long upper shadow stall (pct_5=15%, ar5=3.2, huge upper shadow) -> HARD VETO!
        {
            "stock_code": "600102", "short_name": "高位放量长上影", "industry": "科技",
            "open": 10.0, "high": 11.0, "low": 9.9, "close": 10.1, "change_pct": 1.0,
            "amount": 6.0e8, "turnover_ratio": 12.0, "ma5": 9.6, "ma10": 9.2, "ma20": 8.8, "ma60": 8.2,
            "amount_ma5": 1.8e8, "amount_ma20": 1.5e8, "amount_ratio_5": 3.33, "pct_5": 15.0,
            "volatility_20": 3.5, "high_20": 11.0, "high_60": 11.0, "low_20": 8.5,
            "main_net_inflow": 8e7, "flow_5d": 1.5e8, "flow_20d": 2.5e8, "zt_5d": 2.0,
        },
        # 600103: Bad volume breakdown below MA5 & MA10 -> HARD VETO!
        {
            "stock_code": "600103", "short_name": "放量破位", "industry": "科技",
            "open": 10.1, "high": 10.15, "low": 9.55, "close": 9.60, "change_pct": -3.5,
            "amount": 4.0e8, "turnover_ratio": 6.0, "ma5": 10.0, "ma10": 9.9, "ma20": 9.8, "ma60": 9.5,
            "amount_ma5": 2.0e8, "amount_ma20": 1.8e8, "amount_ratio_5": 2.0, "pct_5": -2.0,
            "volatility_20": 2.5, "high_20": 10.5, "high_60": 10.8, "low_20": 9.4,
            "main_net_inflow": 5e7, "flow_5d": 1.0e8, "flow_20d": 1.8e8, "zt_5d": 1.0,
        },
        # 600104: Good shrinking MA5 pullback with lower shadow -> MUST PASS with shrink pullback tag
        {
            "stock_code": "600104", "short_name": "缩量回踩", "industry": "科技",
            "open": 10.05, "high": 10.15, "low": 9.85, "close": 10.08, "change_pct": 0.3,
            "amount": 1.4e8, "turnover_ratio": 2.5, "ma5": 10.0, "ma10": 9.8, "ma20": 9.5, "ma60": 9.1,
            "amount_ma5": 2.2e8, "amount_ma20": 2.0e8, "amount_ratio_5": 0.64, "pct_5": 3.0,
            "volatility_20": 2.0, "high_20": 10.5, "high_60": 10.8, "low_20": 9.3,
            "main_net_inflow": 2.5e7, "flow_5d": 8e7, "flow_20d": 1.5e8, "zt_5d": 0.0,
        },
    ]
    res = score_four_lanes_frame(pd.DataFrame(rows), action_policy=pol, trade_date="2026-12-18", top_n=8, min_quality_score=65.0)
    picked_by_code = {it["stock_code"]: it for it in res["flat_items"]}
    assert "600101" in picked_by_code
    assert picked_by_code["600101"]["volume_price_tag"] == "放量实体突破"
    assert "600104" in picked_by_code
    assert "缩量回踩" in picked_by_code["600104"]["volume_price_tag"]
    assert "600102" not in picked_by_code  # High-volume long upper-shadow stall vetoed!
    assert "600103" not in picked_by_code  # Volume breakdown vetoed!

    # 09:26 verified auction gate rejects >=+4.0% gap-up & <-3.5% gap-down, passes [-3.5%, +4.0%)
    engine = _sqlite_db()
    pool_doc = {"trade_date": "2026-12-18", "lanes": res["lanes"], "action_policy": pol}
    confirmed = confirm_auction_pool(
        engine,
        pool_doc,
        quotes_by_code={
            "600101": {"open": 11.08, "pre_close": 10.60},  # +4.53% gap -> INVALIDATED
            "600104": {"open": 9.70, "pre_close": 10.08},   # -3.77% gap -> INVALIDATED
        },
        persist=False,
    )
    st_map = {it["stock_code"]: (it["auction_status"], it.get("auction_reason_code")) for it in confirmed["flat_items"]}
    assert st_map["600101"] == ("INVALIDATED", "VERIFIED_GAP_RULE")
    assert st_map["600104"] == ("INVALIDATED", "VERIFIED_GAP_RULE")


def test_bug1_guojin_real_etf_pnl_honest_diagnosis_and_cool_off():
    """Bug 1 regression: 588000 (-19.28%) must NEVER report +0.0% profit; triggers EXIT_STOP & cool_off_guard."""
    from server.common.battle_chain_delivery import (
        build_cash_strategy,
        build_cool_off_guard,
        build_daily_playbook_and_postmortem,
    )
    from server.engine.gj_live_broker import KEY_ORDERS, KEY_SNAPSHOT, _kv_set
    from server.engine.strategy_four_lanes import evaluate_holding_handoffs

    engine = _sqlite_db()
    with engine.begin() as conn:
        _kv_set(conn, KEY_SNAPSHOT, {
            "positions": [{
                "stock_code": "588000", "stock_name": "科创50ETF华夏",
                "qty": 600, "can_use_qty": 600, "avg_price": 1.754,
                "market_value": 849.6, "pnl_pct": -19.28,
            }],
        })
        _kv_set(conn, KEY_ORDERS, [
            {"realized_pnl_pct": -2.1}, {"realized_pnl_pct": -1.5}, {"realized_pnl_pct": -3.2},
        ])

    mt = {
        "trade_date": "2026-12-18",
        "metrics": {"up_coverage_pct": 30.0, "return_median_pct": -0.61},
        "sentiment": {"cycle": "EBB", "label": "退潮防守期"},
        "action_policy": {"action_level": "LIGHT_TRIAL", "action_label": "轻仓试错（防守）", "position_cap_pct": 15, "single_stock_cap_pct": 5, "is_defensive": True},
        "style_switch_facts": {"rotation_chaos": True, "huddle_collapse": False},
        "mainlines": [],
    }
    pool = {"flat_items": [], "lanes": {k: [] for k in LANE_ORDER}, "action_policy": mt["action_policy"]}
    pb = build_daily_playbook_and_postmortem(engine, mt, pool, persist=False)
    hd = pb["real_holdings_diagnosis"]
    assert len(hd) == 1
    assert hd[0]["stock_code"] == "588000"
    assert hd[0]["pnl_pct"] == -19.28
    assert hd[0]["close"] == 1.416  # 849.6 / 600, NEVER cost_price 1.754!
    assert hd[0]["verdict"] == "EXIT_STOP"
    assert "浮盈" not in hd[0]["advice"] and "严禁补仓" in hd[0]["advice"]

    # First-class cash strategy & cool-off guard
    cs = build_cash_strategy(engine, mt, pool)
    assert cs["active"] is True and "空仓休息" in cs["label"]
    cog = build_cool_off_guard(engine)
    assert cog["triggered"] is True and cog["cap_pct"] == 10 and cog["consecutive_losses"] == 3

    # Detail 3: Logic-broken early cut BEFORE -8% hard stop (at -2.0% loss, broke MA5 with volume & outflow while still above MA10!)
    hf = evaluate_holding_handoffs(
        [{"stock_code": "600111", "stock_name": "逻辑证伪票", "lane": "swing", "close": 10.0, "ma5": 10.3, "ma10": 9.95, "ma20": 9.7, "pnl_pct": -2.0, "vol_ratio_5d": 1.6, "main_net_inflow": -3e7, "change_pct": -2.5}],
        {"mainlines": [], "style_switch_facts": {"huddle_collapse": False}},
    )
    assert hf[0]["to_lane"] == "EARLY_CUT" and "逻辑证伪" in hf[0]["rule"]


def test_bug2_and_anti_trap_lifting_sector_cap_execution_plan(monkeypatch):
    """Bug 2 + Details 1,2,4,5: VERIFIED_ACTIVE when total>0, lifting exclusion/warning, sector cap<=3, execution_plan."""
    from server.api.routers import hot_data as hd_router

    pol = {
        "action_level": "EXECUTABLE", "action_label": "可执行",
        "position_cap_pct": 60, "single_stock_cap_pct": 15, "is_defensive": False,
        "active_styles": ["short_term", "swing"], "dormant_styles": ["main_wave", "mainline"],
        "market_mood_score": 65.0,
    }
    rows = []
    # 5 identical-industry stocks (半导体) + 2 other-industry stocks (医药) + 1 huge unlock + 1 warn unlock + 1 anomaly
    for i in range(1, 9):
        ind = "半导体" if i <= 5 else "医药"
        rows.append({
            "stock_code": f"6002{i:02d}", "short_name": f"测试{i}", "industry": ind,
            "open": 10.0, "high": 10.4, "low": 9.95, "close": 10.35, "change_pct": 3.5,
            "amount": float(3e8 + i * 2e7), "turnover_ratio": 4.5,
            "ma5": 10.0, "ma10": 9.8, "ma20": 9.5, "ma60": 9.0,
            "amount_ma5": 2e8, "amount_ma20": 1.8e8, "amount_ratio_5": 1.5,
            "pct_5": 4.0, "pct_10": 82.0 if i == 7 else 6.0,
            "volatility_20": 2.2, "high_20": 10.5, "high_60": 10.8, "low_20": 9.2,
            "main_net_inflow": 4e7, "flow_5d": 1e8, "flow_20d": 1.8e8, "zt_5d": 1.0,
        })
    lift_map = {
        "600201": {"lift_date": "2027-01-05", "ratio_pct": 8.5, "amount_yi": 12.0},  # Huge unlock -> hard excluded!
        "600206": {"lift_date": "2027-01-10", "ratio_pct": 2.1, "amount_yi": 1.5},   # Moderate unlock -> warning flag
    }
    res = score_four_lanes_frame(
        pd.DataFrame(rows), action_policy=pol, trade_date="2026-12-18",
        top_n=8, lifting_risk_map=lift_map, min_quality_score=60.0, max_per_sector=3,
    )
    items = res["flat_items"]
    codes_out = [x["stock_code"] for x in items]
    assert "600201" not in codes_out  # Huge unlock hard excluded!
    assert sum(1 for x in items if x["industry"] == "半导体") <= 3  # Anti fake-diversification cap!
    by_code = {x["stock_code"]: x for x in items}
    assert by_code["600206"]["lifting_risk"]["has_risk"] is True
    assert by_code["600207"]["regulatory_anomaly_risk"]["has_risk"] is True
    ep = items[0]["execution_plan"]
    assert "限价" in ep["buy_order_style"] and "对手价" in ep["stop_order_style"]
    assert ep["probe_tranche_pct"] == 7.5 and len(ep["time_windows"]) == 3

    # Bug 2: recommended_stocks API overwrites stale VERIFIED_EMPTY -> VERIFIED_ACTIVE when unified pool has items
    engine = _sqlite_db()
    monkeypatch.setattr(hd_router, "get_engine", lambda: engine)
    monkeypatch.setattr(hd_router, "_cache_get", lambda k: None)
    monkeypatch.setattr(hd_router, "_cache_set", lambda k, v: None)
    monkeypatch.setattr(
        hd_router,
        "_recommended_stocks_v2",
        lambda *a, **kw: {"date": "2026-12-18", "data": [], "total": 0, "publication_status": "VERIFIED_EMPTY", "note": "verified empty recommendation pool"},
    )
    monkeypatch.setattr(
        "server.engine.strategy_four_lanes.load_action_pool",
        lambda eng, trade_date=None, edition="auto": {
            "status": "READY", "edition": "post_close", "stage": "PRE_AUCTION_WATCH",
            "trade_date": "2026-12-18", "data_cutoff_at": "2026-12-18 15:00:00",
            "action_policy": pol, "flat_items": items[:2], "lanes": res["lanes"],
            "sector_concentration_cap_pct": 20, "intraday_time_windows": ep["time_windows"],
        },
    )
    out = hd_router.recommended_stocks(
        trade_date="2026-12-18",
        strategy="",
        signal_status="",
        start_date="",
        end_date="",
        edition="auto",
        prefer_latest=False,
        expected_run_uid="",
        expected_build_sha="",
        expected_pool_sha256="",
    )
    assert out["total"] == 2
    assert out["publication_status"] == "VERIFIED_ACTIVE"
    assert "VERIFIED_EMPTY" not in out["note"] and out["freshness"]["is_empty"] is False


def test_item7_black_history_hard_veto_and_item8_global_panorama():
    """Item 7 (tiered 180d fatal veto / 365d flaw warning / >365d cleared) + Item 8 (domestic + global A-share mapping)."""
    from server.engine.market_events import build_global_macro_panorama, classify_event_item
    from server.engine.strategy_four_lanes import load_stock_risk_flags, score_four_lanes_frame

    engine = _sqlite_db()
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE st_mine_clearance_tdx (id INTEGER PRIMARY KEY, stock_code VARCHAR(16), short_name VARCHAR(64), score REAL, f_type VARCHAR(64), reason TEXT, etl_sync_at DATETIME)"))
        conn.execute(text("CREATE TABLE st_external_market_context (id INTEGER PRIMARY KEY, symbol VARCHAR(64), display_name VARCHAR(64), price REAL, change_pct REAL, market_time DATETIME, captured_at DATETIME, availability VARCHAR(32))"))
        conn.execute(text("INSERT INTO si_trade_calendar VALUES ('2026-12-18', 1)"))
        for sc, nm in [
            ("600301", "立案高危股"),
            ("600302", "正常审计股"),
            ("600303", "扫雷极危股"),
            ("600304", "近1年瑕疵股"),
            ("600305", "超1年洗白股"),
        ]:
            conn.execute(text("INSERT INTO sm_stock_kline VALUES (:c, '2026-12-18', 1, 0, 10, 10.3, 9.9, 10.2, 10.0, 2.0, 1000000, 200000000)"), {"c": sc})
            conn.execute(text("INSERT INTO sm_stock_snapshot (stock_code, short_name, industry) VALUES (:c, :n, '科技')"), {"c": sc, "n": nm})
        # Tier 1 (<=180d unresolved fatal): 600301 立案调查 -> hard veto!
        conn.execute(text("INSERT INTO si_notice_eastmoney (stock_code, title, notice_date) VALUES ('600301', '关于收到中国证监会《立案告知书》的公告', '2026-09-10')"))
        # Clean boilerplate annual audit -> MUST NOT veto or flag!
        conn.execute(text("INSERT INTO si_notice_eastmoney (stock_code, title, notice_date) VALUES ('600302', '控股股东及其他关联方非经营性资金占用情况汇总表', '2026-04-20')"))
        # Tier 1 mine_clearance >= 80 -> hard veto!
        conn.execute(text("INSERT INTO st_mine_clearance_tdx VALUES (1, '600303', '扫雷极危股', 85.0, '合规雷', '存在重大立案风险', '2026-12-18 12:00:00')"))
        # Tier 2 (<=365d general penalty/warning): 600304 行政处罚决定书 -> warning tag ONLY, NOT excluded!
        conn.execute(text("INSERT INTO si_notice_eastmoney (stock_code, title, notice_date) VALUES ('600304', '关于收到《行政处罚决定书》的公告', '2026-05-10')"))
        # Tier 3 (>365d old penalty): 600305 -> cleared (neither vetoed nor flagged)!
        conn.execute(text("INSERT INTO si_notice_eastmoney (stock_code, title, notice_date) VALUES ('600305', '关于收到《行政处罚决定书》的公告', '2025-05-10')"))
        # Global external context
        conn.execute(text("INSERT INTO st_external_market_context VALUES (1, 'us_semiconductor', '美股半导体ETF', 260.0, 3.2, '2026-12-18 05:00:00', '2026-12-18 08:00:00', 'available')"))
        conn.execute(text("INSERT INTO st_external_market_context VALUES (2, 'gold', '黄金', 2720.0, 1.8, '2026-12-18 05:00:00', '2026-12-18 08:00:00', 'available')"))

    crit_codes, flaw_map = load_stock_risk_flags(engine, "2026-12-18")
    # Tier 1 hard veto
    assert "600301" in crit_codes and "600303" in crit_codes
    # Tier 2 warning only (NOT in crit_codes, IN flaw_map)
    assert "600304" not in crit_codes and "600304" in flaw_map
    # Tier 3 cleared + boilerplate clean (neither vetoed nor flagged!)
    assert "600302" not in crit_codes and "600302" not in flaw_map
    assert "600305" not in crit_codes and "600305" not in flaw_map

    # Verify Tier 2 candidate is kept in scored pool with history_flaw_risk warning attached
    u_df = pd.DataFrame([
        {
            "stock_code": sc, "short_name": nm, "industry": "科技",
            "open": 10.0, "high": 10.3, "low": 9.9, "close": 10.2, "change_pct": 2.0,
            "amount": 2.0e8, "turnover_ratio": 3.0,
        }
        for sc, nm in [
            ("600301", "立案高危股"), ("600302", "正常审计股"), ("600303", "扫雷极危股"),
            ("600304", "近1年瑕疵股"), ("600305", "超1年洗白股"),
        ]
    ])
    pol = {"action_level": "EXECUTABLE", "action_label": "可执行", "position_cap_pct": 60, "single_stock_cap_pct": 15, "active_styles": ["swing", "short_term"], "is_defensive": False}
    sc_out = score_four_lanes_frame(
        u_df, action_policy=pol, trade_date="2026-12-18", top_n=8,
        critical_risk_codes=crit_codes, flaw_risk_map=flaw_map, min_quality_score=40.0,
    )
    by_code = {x["stock_code"]: x for x in sc_out["flat_items"]}
    assert "600301" not in by_code and "600303" not in by_code
    assert "600304" in by_code and by_code["600304"]["history_flaw_risk"]["has_risk"] is True
    assert "历史瑕疵警示" in by_code["600304"]["reason"]
    assert "600305" in by_code and by_code["600305"]["history_flaw_risk"]["has_risk"] is False

    ev_glob = classify_event_item(title="英伟达发布新一代AI算力芯片引发美股大涨", published_at="2026-12-18 07:30:00")
    assert ev_glob["region"] == "GLOBAL"
    assert "AI算力" in ev_glob["global_a_share_mapping"]

    ev_dom = classify_event_item(title="工信部印发国内算力基础设施行动计划", published_at="2026-12-18 07:40:00")
    assert ev_dom["region"] == "DOMESTIC"

    pan = build_global_macro_panorama(engine, cutoff_at="2026-12-18 08:30:00")
    assert pan["status"] == "READY"
    assert "半导体" in pan["bullish_a_share_sectors"] and "黄金" in pan["bullish_a_share_sectors"]


def test_bug_a_single_effective_position_cap_across_all_surfaces(monkeypatch):
    """Bug A regression: single strictest effective_position_cap_pct across recommended-stocks, market-truth, playbook, cash_strategy, execution_plan & WeCom."""
    from server.api.routers import hot_data as hd_router
    from server.common.battle_chain_delivery import (
        build_daily_playbook_and_postmortem,
        load_unified_battle_bundle,
        render_battle_chain_markdown,
    )
    from server.engine.gj_live_broker import KEY_SNAPSHOT, _kv_set
    from server.engine.market_truth import (
        TRUTH_DAILY_KEY,
        _kv_write,
        resolve_effective_position_caps,
    )
    from server.engine.strategy_four_lanes import ACTION_POOL_KEY, POOL_SCHEMA

    # 1. Pure resolution rules: strictest of action_policy, external_gate, cool_off_guard, empty_pool
    c1 = resolve_effective_position_caps(
        {"action_level": "LIGHT_TRIAL", "action_label": "轻仓试错（防守）", "position_cap_pct": 15, "single_stock_cap_pct": 5},
        cool_off_guard={"triggered": True, "cap_pct": 10, "reason": "浮亏 -19.27% 触发回撤刹车线(-8%)"},
        has_candidates=True,
    )
    assert c1["effective_position_cap_pct"] == 10
    assert c1["effective_single_cap_pct"] == 5
    assert c1["recommended_cash_pct"] == 90
    assert c1["binding_source"] == "cool_off_guard" and c1["binding_label"] == "冷静期刹车"

    c2 = resolve_effective_position_caps(
        {"action_level": "EXECUTABLE", "action_label": "可执行", "position_cap_pct": 60, "single_stock_cap_pct": 15},
        external_gate={"worst_change_pct": -3.1, "worst_name": "纳指"},
        cool_off_guard={"triggered": False, "cap_pct": None},
        has_candidates=True,
    )
    assert c2["effective_position_cap_pct"] == 15 and c2["effective_single_cap_pct"] == 5
    assert c2["binding_source"] == "external_gate" and c2["recommended_cash_pct"] == 85

    c3 = resolve_effective_position_caps(
        {"action_level": "WATCH_ONLY", "action_label": "只观察", "position_cap_pct": 0, "single_stock_cap_pct": 0},
        cool_off_guard={"triggered": True, "cap_pct": 10},
        has_candidates=True,
    )
    assert c3["effective_position_cap_pct"] == 0 and c3["effective_single_cap_pct"] == 0 and c3["recommended_cash_pct"] == 100

    # 2. End-to-end consistency across market-truth bundle, playbook, WeCom markdown, and recommended-stocks API
    engine = _sqlite_db()
    with engine.begin() as conn:
        _kv_set(conn, KEY_SNAPSHOT, {
            "positions": [{
                "stock_code": "588000", "stock_name": "科创50ETF华夏",
                "qty": 25000, "can_use_qty": 25000, "avg_price": 1.754,
                "market_value": 35400.0, "pnl_pct": -19.28,
            }],
        })
    raw_pol = {
        "action_level": "LIGHT_TRIAL", "action_label": "轻仓试错（防守）",
        "position_cap_pct": 15, "single_stock_cap_pct": 5, "is_defensive": True,
        "active_styles": ["swing"], "dormant_styles": ["short_term", "main_wave", "mainline"],
    }
    truth_doc = {
        "status": "READY", "trade_date": "2026-12-18", "truth_hash": "h1218",
        "metrics": {"up_coverage_pct": 30.0, "return_median_pct": -0.61, "limit_up_count": 35, "limit_down_count": 12, "total_amount_yi": 14000},
        "sentiment": {"cycle": "EBB", "label": "退潮防守期", "position_cap_pct": 15},
        "no_trade_gate": {"light": "YELLOW", "headline": "退潮防守", "position_cap_pct": 40, "no_trade": False},
        "action_policy": dict(raw_pol),
        "style_switch_facts": {"rotation_chaos": True, "huddle_collapse": False},
        "mainlines": [{"name": "AI算力", "stage": "FERMENT", "stage_label": "发酵", "change_pct": 2.1, "limit_up_count": 6, "persistence_5d": 3}],
    }
    item0 = {
        "stock_code": "600785", "stock_name": "新华百货", "industry": "商贸零售", "lane": "swing", "lane_name": "波段",
        "close": 11.8, "change_pct": 2.3, "amount_yi": 2.5, "score": 88.0, "role": "低吸",
        "stop_loss_price": 10.7, "hard_stop_price": 10.7, "take_profit_1": 14.9, "risk_reward_ratio": 2.5,
        "position_cap_pct": 15, "single_stock_cap_pct": 5,
        "execution_plan": {"buy_order_style": "限价区间挂单", "stop_order_style": "对手价", "probe_tranche_pct": 7.5, "add_tranche_pct": 7.5},
    }
    from server.engine.verified_strategy import VERIFIED_STRATEGY_VERSION
    pool_doc = {
        "schema": POOL_SCHEMA, "status": "READY", "edition": "post_close", "stage": "PRE_AUCTION_WATCH",
        "verified_strategy_version": VERIFIED_STRATEGY_VERSION,
        "trade_date": "2026-12-18", "data_cutoff_at": "2026-12-18 15:00:00",
        "action_policy": dict(raw_pol), "position_cap_pct": 15, "single_stock_cap_pct": 5,
        "flat_items": [dict(item0)], "lanes": {"short_term": [], "swing": [dict(item0)], "main_wave": [], "mainline": []},
    }
    _kv_write(engine, TRUTH_DAILY_KEY, {"schema": "s", "updated_at": "2026-12-20 23:50:00", "by_date": {"2026-12-18": truth_doc}})
    _kv_write(engine, ACTION_POOL_KEY, {"schema": POOL_SCHEMA, "updated_at": "2026-12-20 23:50:00", "by_date": {"2026-12-18": pool_doc}})
    build_daily_playbook_and_postmortem(engine, truth_doc, pool_doc, persist=True, allow_llm=False)

    bundle = load_unified_battle_bundle(engine, trade_date="2026-12-18")
    assert bundle["effective_position_cap_pct"] == 10
    assert bundle["effective_single_cap_pct"] == 5
    assert bundle["cap_binding_label"] == "冷静期刹车"
    assert bundle["market_truth"]["action_policy"]["position_cap_pct"] == 10
    assert bundle["cash_strategy"]["recommended_cash_pct"] == 90
    assert "≤10%" in bundle["daily_playbook"]["scenarios"][0]["action"]
    assert "≤15%" not in bundle["daily_playbook"]["scenarios"][0]["action"]
    assert bundle["action_pool"]["flat_items"][0]["execution_plan"]["probe_tranche_pct"] == 2.5

    md = render_battle_chain_markdown(
        "premarket",
        market_truth=bundle["market_truth"],
        action_pool=bundle["action_pool"],
        daily_playbook=bundle["daily_playbook"],
    )["markdown"]
    assert "≤10%" in md and "冷静期刹车" in md and "≤40%" not in md and "总仓 `≤15%`" not in md

    # Recommended-stocks API must report the exact same 10 / 5 / 90 / 2.5%
    monkeypatch.setattr(hd_router, "get_engine", lambda: engine)
    monkeypatch.setattr(hd_router, "_cache_get", lambda *a, **kw: None)
    monkeypatch.setattr(hd_router, "_cache_set", lambda *a, **kw: None)
    monkeypatch.setattr(hd_router, "_recommended_stocks_v2", lambda *a, **kw: {"date": "2026-12-18", "data": [], "total": 0})
    rec = hd_router.recommended_stocks(
        trade_date="2026-12-18", strategy="", signal_status="", start_date="", end_date="",
        edition="auto", prefer_latest=False, expected_run_uid="", expected_build_sha="", expected_pool_sha256="",
    )
    assert rec["effective_position_cap_pct"] == 10
    assert rec["effective_single_cap_pct"] == 5
    assert rec["cap_binding_label"] == "冷静期刹车"
    assert rec["action_policy"]["position_cap_pct"] == 10
    assert rec["cash_strategy"]["recommended_cash_pct"] == 90
    assert rec["data"][0]["position_cap_pct"] == 10
    assert rec["data"][0]["execution_plan"]["probe_tranche_pct"] == 2.5


def test_bug_b_multi_worker_cache_invalidation_on_db_version_bump(monkeypatch):
    """Bug B regression: simulate 2 independent uvicorn worker caches; DB update invalidates BOTH workers immediately."""
    from server.api.routers import hot_data as hd_router
    from server.common.battle_chain_delivery import PLAYBOOK_HISTORY_KEY
    from server.engine import solo_cockpit as sc_mod
    from server.engine.market_truth import _kv_write, read_unified_db_version

    engine = _sqlite_db()
    # Version 1 in DB (old 23:27 playbook: 588000 pnl_pct=0.0, HOLD_WATCH)
    _kv_write(engine, PLAYBOOK_HISTORY_KEY, {
        "schema": "pb.v1",
        "updated_at": "2026-12-20 23:27:00",
        "by_date": {"2026-12-18": {"updated_at": "2026-12-20 23:27:00", "real_holdings_diagnosis": [{"stock_code": "588000", "pnl_pct": 0.0, "verdict": "HOLD_WATCH"}]}},
    })
    v1 = read_unified_db_version(engine)
    assert v1

    # Simulate two independent uvicorn workers with separate process-local _CACHE dicts
    worker_a_cache: dict = {}
    worker_b_cache: dict = {}
    build_calls = {"n": 0}

    def _fake_bundle(eng, trade_date=None):
        from server.engine.market_truth import _kv_read
        build_calls["n"] += 1
        pb_doc = (_kv_read(eng, PLAYBOOK_HISTORY_KEY) or {}).get("by_date", {}).get("2026-12-18", {})
        return {
            "status": "READY", "trade_date": "2026-12-18",
            "effective_caps": {"effective_position_cap_pct": 10, "effective_single_cap_pct": 5, "binding_source": "cool_off_guard", "binding_label": "冷静期刹车"},
            "market_truth": {"trade_date": "2026-12-18", "metrics": {"total_count": 100, "up_count": 40, "down_count": 60, "up_coverage_pct": 40.0}, "sentiment": {"cycle": "EBB", "label": "退潮"}, "no_trade_gate": {"light": "YELLOW", "headline": "防守"}, "action_policy": {"action_level": "LIGHT_TRIAL", "action_label": "轻仓试错", "position_cap_pct": 10, "single_stock_cap_pct": 5}, "mainlines": []},
            "action_pool": {"status": "READY", "edition": "post_close", "stage": "PRE_AUCTION_WATCH", "trade_date": "2026-12-18", "lanes": {}, "flat_items": []},
            "daily_playbook": pb_doc,
            "cash_strategy": {"recommended_cash_pct": 90},
            "cool_off_guard": {"triggered": True, "cap_pct": 10},
        }

    monkeypatch.setattr("server.common.battle_chain_delivery.load_unified_battle_bundle", _fake_bundle)
    monkeypatch.setattr(sc_mod, "evaluate_external_market_gate", lambda conn: {"status": "CLEAR"})
    monkeypatch.setattr(sc_mod, "evaluate_account_drawdown_governor", lambda conn: {"position_scale": 1.0})
    monkeypatch.setattr(sc_mod, "evaluate_premarket_health", lambda conn, td: {"status": "OK"})
    monkeypatch.setattr(sc_mod, "evaluate_sector_crowding", lambda conn, td, inds: {})
    monkeypatch.setattr(sc_mod, "screen_landmines", lambda conn, codes, td, fm=None: {})
    monkeypatch.setattr(sc_mod, "get_shadow_and_deviation_summary", lambda conn, td, h: {})
    monkeypatch.setattr(sc_mod, "_load_ai_theme_radar", lambda eng, td: ([], {}))
    monkeypatch.setattr("server.engine.gj_live_broker.load_real_guojin_positions", lambda conn: [])
    # Minimal tables for solo_cockpit read queries
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE IF NOT EXISTS st_position_lot_v2 (stock_code VARCHAR(16), cost_price REAL, remaining_quantity INTEGER)"))

    # Warm BOTH workers on v1
    monkeypatch.setattr(sc_mod, "_CACHE", worker_a_cache)
    res_a1 = sc_mod.build_solo_cockpit(engine)
    monkeypatch.setattr(sc_mod, "_CACHE", worker_b_cache)
    res_b1 = sc_mod.build_solo_cockpit(engine)
    assert res_a1["daily_playbook"]["real_holdings_diagnosis"][0]["verdict"] == "HOLD_WATCH"
    assert res_b1["daily_playbook"]["real_holdings_diagnosis"][0]["verdict"] == "HOLD_WATCH"
    assert len(worker_a_cache) == 1 and len(worker_b_cache) == 1

    # DB updates to Version 2 (23:51 playbook: 588000 pnl_pct=-19.28, EXIT_STOP)
    _kv_write(engine, PLAYBOOK_HISTORY_KEY, {
        "schema": "pb.v1",
        "updated_at": "2026-12-20 23:51:00",
        "by_date": {"2026-12-18": {"updated_at": "2026-12-20 23:51:00", "real_holdings_diagnosis": [{"stock_code": "588000", "pnl_pct": -19.28, "verdict": "EXIT_STOP"}]}},
    })
    v2 = read_unified_db_version(engine)
    assert v2 != v1

    # BOTH workers (with warm in-memory caches still well inside 1800s TTL!) must immediately return v2!
    monkeypatch.setattr(sc_mod, "_CACHE", worker_a_cache)
    res_a2 = sc_mod.build_solo_cockpit(engine)
    monkeypatch.setattr(sc_mod, "_CACHE", worker_b_cache)
    res_b2 = sc_mod.build_solo_cockpit(engine)
    assert res_a2["daily_playbook"]["real_holdings_diagnosis"][0]["pnl_pct"] == -19.28
    assert res_a2["daily_playbook"]["real_holdings_diagnosis"][0]["verdict"] == "EXIT_STOP"
    assert res_b2["daily_playbook"]["real_holdings_diagnosis"][0]["pnl_pct"] == -19.28
    assert res_b2["daily_playbook"]["real_holdings_diagnosis"][0]["verdict"] == "EXIT_STOP"

    # Also verify hot_data.recommended_stocks latest process cache invalidates on DB version bump across 2 workers
    hd_worker_a_store: dict = {}
    hd_worker_a_vers: dict = {}
    hd_worker_b_store: dict = {}
    hd_worker_b_vers: dict = {}
    monkeypatch.setattr(hd_router, "get_engine", lambda: engine)
    monkeypatch.setattr(hd_router, "_is_monitor_trading_time", lambda: False)
    calls = {"n": 0}
    def _fake_v2(*a, **kw):
        calls["n"] += 1
        return {"date": "2026-12-18", "data": [], "total": 0, "seq": calls["n"]}
    monkeypatch.setattr(hd_router, "_recommended_stocks_v2", _fake_v2)

    from collections import OrderedDict
    hd_worker_a_store = OrderedDict()
    hd_worker_b_store = OrderedDict()
    monkeypatch.setattr(hd_router, "_cache_store", hd_worker_a_store)
    monkeypatch.setattr(hd_router, "_recommended_cache_versions", hd_worker_a_vers)
    ra1 = hd_router.recommended_stocks("", "", "")
    monkeypatch.setattr(hd_router, "_cache_store", hd_worker_b_store)
    monkeypatch.setattr(hd_router, "_recommended_cache_versions", hd_worker_b_vers)
    rb1 = hd_router.recommended_stocks("", "", "")
    assert ra1["seq"] == 1 and rb1["seq"] == 2

    # Bump DB version -> BOTH workers must miss stale cache and recompute!
    _kv_write(engine, PLAYBOOK_HISTORY_KEY, {"schema": "pb.v1", "updated_at": "2026-12-21 08:30:05", "by_date": {}})
    monkeypatch.setattr(hd_router, "_cache_store", hd_worker_a_store)
    monkeypatch.setattr(hd_router, "_recommended_cache_versions", hd_worker_a_vers)
    ra2 = hd_router.recommended_stocks("", "", "")
    monkeypatch.setattr(hd_router, "_cache_store", hd_worker_b_store)
    monkeypatch.setattr(hd_router, "_recommended_cache_versions", hd_worker_b_vers)
    rb2 = hd_router.recommended_stocks("", "", "")
    assert ra2["seq"] == 3 and rb2["seq"] == 4


def test_intraday_live_quote_overlay_and_preclose_post_close_hard_gate(monkeypatch):
    """Bug 1 (sm_stock_current live quote overlay) + Bug 2 (block pre-15:00 bogus post_close writes)."""
    from datetime import datetime as _dt
    from server.api.routers import hot_data as hd_router
    from server.engine import market_truth as mt_mod
    from server.engine import strategy_four_lanes as fl_mod

    engine = _sqlite_db()
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE sm_stock_current (stock_code VARCHAR(16), price REAL, change_pct REAL, snapshot_at DATETIME)"))
        conn.execute(text("INSERT INTO sm_stock_kline VALUES ('600785', '2026-12-18', 1, 0, 11.1, 11.8, 11.0, 11.58, 10.96, 5.66, 2000000, 220000000)"))
        conn.execute(text("INSERT INTO sm_stock_current VALUES ('600785', 11.51, -0.60, '2026-12-21 09:49:50')"))

    # Freeze Shanghai time to 2026-12-21 09:45:00 (intraday, before 15:00 close!)
    monkeypatch.setattr(mt_mod, "_now_shanghai", lambda: _dt(2026, 12, 21, 9, 45, 0))
    monkeypatch.setattr(fl_mod, "_now_shanghai", lambda: _dt(2026, 12, 21, 9, 45, 0))

    # Bug 2: Hard gate MUST reject 2026-12-21 post_close before 15:00 and fall back to 2026-12-18!
    ready21, reason21 = mt_mod.is_post_close_trade_date_ready(engine, "2026-12-21")
    assert ready21 is False and reason21 == "before_market_close_1500"
    ready18, reason18 = mt_mod.is_post_close_trade_date_ready(engine, "2026-12-18")
    assert ready18 is True and reason18 == "ok"
    assert mt_mod.resolve_latest_trade_date(engine, "2026-12-21") == "2026-12-18"

    # Attempting build_four_lane_pool for unclosed 2026-12-21 MUST NOT persist a bogus empty post_close pool!
    unavail = fl_mod.build_four_lane_pool(
        engine,
        {"status": "READY", "trade_date": "2026-12-21", "action_policy": {}, "sentiment": {}},
        trade_date="2026-12-21",
        persist=True,
    )
    assert unavail["status"] == "UNAVAILABLE" and unavail["reason"] == "before_market_close_1500"

    # Even if a bogus 2026-12-21 post_close bucket somehow exists in KV, load_action_pool ignores it before 15:00!
    valid_18 = {
        "schema": fl_mod.POOL_SCHEMA, "status": "READY", "edition": "post_close", "stage": "PRE_AUCTION_WATCH",
        "trade_date": "2026-12-18", "data_cutoff_at": "2026-12-18 15:00:00",
        "action_policy": {"action_level": "LIGHT_TRIAL", "action_label": "轻仓试错（防守）", "position_cap_pct": 15, "single_stock_cap_pct": 5},
        "flat_items": [{"stock_code": "600785", "stock_name": "新华百货", "industry": "商贸零售", "lane": "swing", "lane_name": "波段", "close": 11.58, "change_pct": 5.66, "amount_yi": 2.2, "score": 88.0}],
        "lanes": {"short_term": [], "swing": [], "main_wave": [], "mainline": []},
    }
    bogus_21 = {
        "schema": fl_mod.POOL_SCHEMA, "status": "READY", "edition": "post_close",
        "trade_date": "2026-12-21", "data_cutoff_at": "2026-12-21 15:00:00", "flat_items": [], "lanes": {},
    }
    mt_mod._kv_write(engine, fl_mod.ACTION_POOL_KEY, {"schema": fl_mod.POOL_SCHEMA, "by_date": {"2026-12-18": valid_18, "2026-12-21": bogus_21}})
    loaded = fl_mod.load_action_pool(engine)
    assert loaded["trade_date"] == "2026-12-18" and len(loaded["flat_items"]) == 1

    # Bug 1: /api/hot-data/recommended-stocks overlays live sm_stock_current (-0.60%) while preserving signal (+5.66%)
    monkeypatch.setattr(hd_router, "get_engine", lambda: engine)
    monkeypatch.setattr(hd_router, "_cache_get", lambda *a, **kw: None)
    monkeypatch.setattr(hd_router, "_cache_set", lambda *a, **kw: None)
    monkeypatch.setattr(hd_router, "_recommended_stocks_v2", lambda *a, **kw: {"date": "2026-12-18", "data": [], "total": 0})
    rec = hd_router.recommended_stocks("", "", "")
    assert rec["total"] == 1 and rec["date"] == "2026-12-18"
    assert rec["quote_is_live"] is True and rec["live_snapshot_at"] == "2026-12-21 09:49:50"
    row0 = rec["data"][0]
    assert row0["price"] == 11.51 and row0["live_price"] == 11.51
    assert row0["change_pct"] == -0.60 and row0["live_change_pct"] == -0.60
    assert row0["signal_close"] == 11.58 and row0["signal_change_pct"] == 5.66
    assert row0["quote_is_live"] is True


def test_bug3_morning_delivery_lane_catchup_and_analysis_fast_release():
    """Bug 3 regression: 08:30/09:26 tasks use dedicated delivery lane + bounded catchup; release_catchup analysis_fast is bounded."""
    from datetime import datetime as _dt
    from server.api import scheduler_runtime as sr

    for tt in ("recommend_premarket_refresh", "battle_chain_auction", "battle_chain_review", "battle_chain_weekly", "zhukuang_funnel_daily"):
        assert tt in sr.USER_DELIVERY_LANE_TASK_TYPES
        assert tt in sr.CRITICAL_CRON_CATCHUP_TASK_TYPES
        assert sr._uses_delivery_lane({"task_type": tt}) is True

    # 08:30 premarket refresh missed by 5 minutes (08:35) MUST catch up; at 09:30 (past 55m window) MUST NOT run!
    row_150 = {"task_type": "recommend_premarket_refresh", "cron_time": "08:30", "last_triggered_at": None, "last_run_status": "pending"}
    assert sr._overdue_cron_allowed(row_150, now=_dt(2026, 12, 21, 8, 35), cron_time="08:30", startup_time=_dt(2026, 12, 20, 23, 45)) is True
    assert sr._overdue_cron_allowed(row_150, now=_dt(2026, 12, 21, 9, 30), cron_time="08:30", startup_time=_dt(2026, 12, 20, 23, 45)) is False

    # 09:26 auction missed by 3 minutes (09:29) MUST catch up; at 10:00 (past 15m window) MUST NOT run!
    row_146 = {"task_type": "battle_chain_auction", "cron_time": "09:26", "last_triggered_at": None, "last_run_status": "pending"}
    assert sr._overdue_cron_allowed(row_146, now=_dt(2026, 12, 21, 9, 29), cron_time="09:26", startup_time=_dt(2026, 12, 20, 23, 45)) is True
    assert sr._overdue_cron_allowed(row_146, now=_dt(2026, 12, 21, 10, 0), cron_time="09:26", startup_time=_dt(2026, 12, 20, 23, 45)) is False

    # release_catchup analysis_fast is bounded (60m), while ordinary cron preserves existing contract
    assert sr._task_timeout_minutes({"task_type": "analysis_fast", "_trigger_source": "release_catchup"}) == 60
    assert sr._task_timeout_minutes({"task_type": "analysis_fast", "cron_time": "22:20"}) is None
