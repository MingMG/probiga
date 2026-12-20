# -*- coding: utf-8 -*-
"""Regression tests for the unified MarketTruth -> FourLanes recommendation chain."""
from __future__ import annotations

from datetime import date, datetime, timedelta
from decimal import Decimal

import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.pool import StaticPool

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

    # Icepoint first repair -> TRIAL_REPAIR (30%/10%)
    pol_rep = evaluate_recommend_action_policy(
        {"total_count": 5578, "up_coverage_pct": 52.0, "return_median_pct": 0.4, "limit_up_count": 55, "limit_down_count": 6, "total_amount_yi": 16000.0},
        recent_metrics=[{"up_coverage_pct": 22.0, "return_median_pct": -1.5, "limit_up_count": 30, "limit_down_count": 35, "total_amount_yi": 14000.0}],
    )
    assert pol_rep["action_level"] == "TRIAL_REPAIR"
    assert pol_rep["position_cap_pct"] == 30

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
    res = score_four_lanes_frame(pd.DataFrame(rows), action_policy=pol_def, trade_date="2026-12-18", top_n=8)
    assert len(res["flat_items"]) == 8
    assert all(len(res["lanes"][k]) == 2 for k in LANE_ORDER)
    assert all(it["action_level"] == "LIGHT_TRIAL" and it["stop_loss_price"] < it["close"] and it["risk_reward_ratio"] > 0 for it in res["flat_items"])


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
    post_close = {
        "schema": POOL_SCHEMA, "status": "READY", "edition": "post_close",
        "trade_date": prev_d, "data_cutoff_at": f"{prev_d} 15:00:00",
        "action_policy": {"action_level": "LIGHT_TRIAL", "action_label": "轻仓试错（防守）", "position_cap_pct": 15, "single_stock_cap_pct": 5},
        "lanes": {"short_term": [items[0]], "swing": [items[1]], "main_wave": [items[2]], "mainline": []},
        "flat_items": items, "total_candidates": 3,
    }
    _kv_write(engine, ACTION_POOL_KEY, {"schema": POOL_SCHEMA, "by_date": {prev_d: {**post_close, "editions": {"post_close": post_close}}}})

    monkeypatch.setattr("server.engine.solo_risk_guard.evaluate_external_market_gate", lambda conn: {"label": "外盘平稳", "anti_nuclear": False, "items": []})
    res = refresh_premarket_recommend_pool(engine, execution_date=exec_d, cutoff_time="08:30:00", persist=True)
    assert res["status"] == "OK"
    assert res["data_cutoff_at"] == "2026-12-21 08:30:00"
    kept_codes = [x["stock_code"] for x in res["items"]]
    removed_codes = [x["stock_code"] for x in res["removed_items"]]
    assert "600001" in removed_codes  # pre-08:30 critical notice excluded
    assert "600002" in kept_codes     # post-08:30 notice did NOT leak!
    assert next(x for x in res["items"] if x["stock_code"] == "600003")["premarket_adjustment"] == "BOOSTED"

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
