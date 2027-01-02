# -*- coding: utf-8 -*-
"""Regression suite for the Verified Dual-Wallet Pure A-Share System (dual-wallet-v1-20261227)."""
from __future__ import annotations

from tests.test_unified_paper_causality import freeze_paper, review, seed_paper_minutes

from datetime import date, datetime, timedelta
from typing import Any

import pandas as pd
from sqlalchemy import create_engine, text

from biz.analysis.premarket_recommend_refresh import refresh_premarket_recommend_pool
from server.engine.gj_live_broker import UNIFIED_SIGNAL_AUTO_ORDER_FROZEN
from server.engine.market_truth import _kv_read, _kv_write
from server.engine.solo_risk_guard import sync_unified_paper_ledger
from server.engine.strategy_evolution import (
    AUTO_WEIGHT_EVOLUTION_FROZEN,
    evaluate_and_evolve_daily,
    get_active_lane_weights,
)
from server.engine.strategy_four_lanes import (
    ACTION_POOL_KEY,
    LANE_ORDER,
    POOL_SCHEMA,
    build_four_lane_pool,
    confirm_auction_pool,
)
from server.engine.verified_strategy import (
    FLOW_AUDIT_KEY,
    MAX_PER_INDUSTRY,
    MIN_FLOW_COVERAGE,
    SELECTION_RULE_VERSION,
    VERIFIED_STRATEGY_VERSION,
    build_operation_plan,
    build_post_close_plan,
    compute_mainline_radar,
    flow_coverage_sufficient,
    record_flow_audit_snapshot,
)


def _make_db():
    eng = create_engine("sqlite:///:memory:")
    with eng.begin() as conn:
        conn.execute(text("CREATE TABLE si_trade_calendar (trade_date VARCHAR(10) PRIMARY KEY, trade_status INT)"))
        conn.execute(text("""
            CREATE TABLE sm_stock_kline (
                stock_code VARCHAR(16), trade_date VARCHAR(10), k_type INT, adjust_type INT,
                open REAL, high REAL, low REAL, close REAL, pre_close REAL,
                change_pct REAL, volume REAL, amount REAL
            )
        """))
        conn.execute(text("""
            CREATE TABLE sm_stock_capital_flow_daily (
                stock_code VARCHAR(16), trade_date VARCHAR(10), main_net_inflow REAL,
                super_large_net_inflow REAL, large_net_inflow REAL,
                medium_net_inflow REAL, small_net_inflow REAL
            )
        """))
        conn.execute(text("""
            CREATE TABLE sm_stock_snapshot (
                stock_code VARCHAR(16) PRIMARY KEY, short_name VARCHAR(64), industry VARCHAR(64),
                open REAL, price REAL, pre_close REAL, change_pct REAL,
                amount REAL, turnover_ratio REAL, pe_ttm REAL, total_mv REAL, is_st INT DEFAULT 0
            )
        """))
        conn.execute(text("""
            CREATE TABLE si_notice_eastmoney (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                stock_code VARCHAR(16), title TEXT, notice_date VARCHAR(10),
                source_time VARCHAR(32), received_at VARCHAR(32), etl_sync_at VARCHAR(32)
            )
        """))
        conn.execute(text("""
            CREATE TABLE st_external_market_context (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                snapshot_id VARCHAR(64), context_date VARCHAR(10), captured_at VARCHAR(32),
                source VARCHAR(64), symbol VARCHAR(64), display_name VARCHAR(64),
                price REAL, change_pct REAL, previous_close REAL,
                market_time VARCHAR(32), availability VARCHAR(32), payload_json TEXT
            )
        """))
        conn.execute(text("""
            CREATE TABLE st_news_flash (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                title TEXT, content TEXT, publish_time VARCHAR(32), level VARCHAR(8), stocks TEXT
            )
        """))
        conn.execute(text("""
            CREATE TABLE st_strategy_center_config (
                strategy_key VARCHAR(128) PRIMARY KEY, enabled INT DEFAULT 0, base_weight REAL DEFAULT 0,
                config_json TEXT, version INT DEFAULT 1, updated_by VARCHAR(64), updated_at VARCHAR(32)
            )
        """))
    return eng


def _trading_days(n: int = 30, start: date = date(2026, 11, 2)) -> list[str]:
    out: list[str] = []
    cur = start
    while len(out) < n:
        if cur.weekday() < 5:
            out.append(cur.isoformat())
        cur += timedelta(days=1)
    return out


def _seed_market(
    eng,
    *,
    mode: str,  # "icepoint" | "routine" | "crash_lock"
    include_flow_last_day: bool = True,
) -> tuple[str, str]:
    """Seed 26 trading days of clean synthetic mainboard stocks for a target regime."""
    days = _trading_days(28)
    td = days[24]
    next_td = days[25]
    with eng.begin() as conn:
        for d in days:
            conn.execute(text("INSERT INTO si_trade_calendar VALUES (:d, 1)"), {"d": d})
        # 20 background market stocks + 4 qualified candidates (3 in 电子 to test MAX_PER_INDUSTRY=2, 1 in 医药生物)
        stocks: list[tuple[str, str, str, bool]] = [
            ("600101", "强势电子A", "电子", True),
            ("600102", "强势电子B", "电子", True),
            ("600103", "强势电子C", "电子", True),
            ("002201", "稳健医药A", "医药生物", True),
        ]
        for i in range(20):
            stocks.append((f"6005{i:02d}", f"普通股{i}", "机械设备" if i % 2 == 0 else "基础化工", False))

        for sc, nm, ind, _ in stocks:
            conn.execute(
                text("INSERT INTO sm_stock_snapshot VALUES (:c,:n,:ind,10,10,10,0,3e8,3.0,20,1e10,0)"),
                {"c": sc, "n": nm, "ind": ind},
            )

        for idx, d in enumerate(days[:25]):
            for rank_i, (sc, nm, ind, is_cand) in enumerate(stocks):
                if mode == "icepoint":
                    if idx < 23:
                        pct = 0.4 if not is_cand else 0.3
                    elif idx == 23:
                        pct = -1.5 if not is_cand else 0.2
                    else:  # target icepoint day: 20/24 down (up=16.7% < 22%), 4 candidates resilient!
                        pct = 2.5 if is_cand else -2.8
                elif mode == "routine":
                    pct = 0.35 if idx < 24 else (2.2 if is_cand else 0.4)
                else:  # crash_lock: steep 10-day drop <= -8%
                    pct = 0.2 if idx < 14 else -1.2

                # Geometric price path
                if idx == 0:
                    pre = 10.0
                else:
                    pre = conn.execute(
                        text("SELECT close FROM sm_stock_kline WHERE stock_code=:c AND trade_date=:d"),
                        {"c": sc, "d": days[idx - 1]},
                    ).scalar()
                cl = round(float(pre) * (1.0 + pct / 100.0), 4)
                amt = (3.5e8 if is_cand else 2.2e8) * (0.85 if (mode == "icepoint" and idx == 24 and not is_cand) else 1.0)
                conn.execute(
                    text("INSERT INTO sm_stock_kline VALUES (:c,:d,1,0,:op,:hi,:lo,:cl,:pre,:pct,1000000,:amt)"),
                    {"c": sc, "d": d, "op": pre, "hi": max(pre, cl), "lo": min(pre, cl), "cl": cl, "pre": pre, "pct": pct, "amt": amt},
                )
                if idx < 24 or include_flow_last_day:
                    # Candidates have positive 5-day & daily inflow; distinct magnitudes for deterministic ranking
                    flow = (3.0e7 - rank_i * 2.0e6) if is_cand else -1.0e7
                    conn.execute(
                        text("INSERT INTO sm_stock_capital_flow_daily VALUES (:c,:d,:f,0,0,0,0)"),
                        {"c": sc, "d": d, "f": flow},
                    )
    return td, next_td


def test_flow_coverage_gate_and_immutable_audit_log():
    # Full-market scale strictly requires >= 5000 rows & >= 90% coverage
    ok_low, req_low = flow_coverage_sufficient(4999, 5100, min_flow=MIN_FLOW_COVERAGE)
    assert ok_low is False and req_low == MIN_FLOW_COVERAGE
    ok_hi, _ = flow_coverage_sufficient(5020, 5100, min_flow=MIN_FLOW_COVERAGE)
    assert ok_hi is True

    # Missing flow on target day returns WAITING_DATA and blocks selection
    eng = _make_db()
    td, _ = _seed_market(eng, mode="routine", include_flow_last_day=False)
    plan = build_post_close_plan(eng, td)
    assert plan["status"] == "WAITING_DATA"
    assert "资金流" in plan["reason"]

    # Immutable first-capture audit log detects late backfill revision
    sample = [{"stock_code": "600101", "main_net_inflow": 3.0e7, "cf5": 1.2e8}]
    a1 = record_flow_audit_snapshot(
        eng, trade_date=td, flow_coverage_count=5050, flow_fingerprint="sha_initial_1",
        sample_flows=sample, captured_at=f"{td} 18:15:00",
    )
    assert a1["revised_after_first_capture"] is False
    assert a1["first_capture"]["flow_fingerprint"] == "sha_initial_1"

    a2 = record_flow_audit_snapshot(
        eng, trade_date=td, flow_coverage_count=5050, flow_fingerprint="sha_initial_1",
        sample_flows=sample, captured_at=f"{td} 20:00:00",
    )
    assert a2["revised_after_first_capture"] is False

    a3 = record_flow_audit_snapshot(
        eng, trade_date=td, flow_coverage_count=5080, flow_fingerprint="sha_backfilled_2",
        sample_flows=sample, captured_at=f"{td} 23:10:00",
    )
    assert a3["revised_after_first_capture"] is True
    assert a3["first_capture"]["flow_fingerprint"] == "sha_initial_1"
    assert a3["latest_capture"]["flow_fingerprint"] == "sha_backfilled_2"
    persisted = _kv_read(eng, FLOW_AUDIT_KEY)
    assert persisted["by_date"][td]["revised_after_first_capture"] is True


def test_verified_icepoint_routine_crash_lock_industry_cap_and_radar():
    # 1. Icepoint day: main wallet (70% / 4 slots, stop 0.935), MAX_PER_INDUSTRY=2 caps 电子 at 2 + keeps 医药生物
    eng_ice = _make_db()
    td_ice, _ = _seed_market(eng_ice, mode="icepoint", include_flow_last_day=True)
    plan_ice = build_post_close_plan(eng_ice, td_ice)
    assert plan_ice["status"] == "READY"
    assert plan_ice["market"]["icepoint_on"] is True
    ice_picks = plan_ice["candidates"]["icepoint"]
    assert len(ice_picks) == 3  # 2 from 电子 (capped from 3) + 1 from 医药生物
    assert sum(1 for x in ice_picks if x["industry"] == "电子") == MAX_PER_INDUSTRY

    # 50k operation card math (strict floor below +4% boundary, unified -5.0% iron hard stop & +7.5% partial TP)
    import math
    vp = build_operation_plan(ice_picks[0], signal_date=td_ice, buy_date="2026-12-07", sell_date="2026-12-08", rank=1)
    assert vp["wallet"] == "main"
    assert vp["account_capital_yuan"] == 50_000.0
    assert vp["shares"] % 100 == 0 and vp["shares"] > 0
    assert vp["limit_price"] == math.floor((ice_picks[0]["close"] * 1.04 - 1e-9) * 100.0) / 100.0
    assert vp["limit_price"] < ice_picks[0]["close"] * 1.04
    vp_20 = build_operation_plan({"strategy_key": "icepoint", "close": 20.00}, signal_date=td_ice, buy_date="2026-12-07", sell_date="2026-12-08", rank=1)
    assert vp_20["limit_price"] == 20.79
    assert vp["stop_price"] == round(ice_picks[0]["close"] * 0.95, 2)
    assert vp["partial_tp_price"] == round(ice_picks[0]["close"] * 1.075, 2)
    assert vp["max_loss_yuan"] > 0

    # 2. Routine/ordinary day without icepoint or active mainline cluster stays clean cash (no blind routine drag!)
    eng_rt = _make_db()
    td_rt, _ = _seed_market(eng_rt, mode="routine", include_flow_last_day=True)
    plan_rt = build_post_close_plan(eng_rt, td_rt)
    assert plan_rt["status"] == "READY"
    assert plan_rt["candidates"]["icepoint"] == []
    assert plan_rt["candidates"]["domestic_mainline"] == []

    # 3. Crash lock (ret10 <= -8%): zero picks across all strategies
    eng_cr = _make_db()
    td_cr, _ = _seed_market(eng_cr, mode="crash_lock", include_flow_last_day=True)
    plan_cr = build_post_close_plan(eng_cr, td_cr)
    assert plan_cr["status"] == "READY"
    assert plan_cr["market"]["crash_lock"] is True
    assert plan_cr["candidates"]["icepoint"] == []
    assert plan_cr["candidates"]["domestic_mainline"] == []

    # 4. Observation-only mainline radar: displays sector clusters with ZERO buy/sell price fields
    df_radar = pd.DataFrame([
        {"name": f"算力大票{i}", "industry": "通信", "amt5": 3.0e9, "close": 50.0, "ma5": 48.0, "ma20": 45.0, "ma60": 40.0, "ret20": 24.0, "dist_hi20": -2.0}
        for i in range(4)
    ])
    radar = compute_mainline_radar(df_radar, mkt_ret20=2.0)
    assert radar["active"] is True
    assert radar["sectors"][0]["industry"] == "通信"
    assert radar["sectors"][0]["core_count"] == 4
    for sec in radar["sectors"]:
        for forbidden in ("entry_price", "limit_price", "stop_price", "buy_instruction"):
            assert forbidden not in sec


def test_premarket_waiting_rebuild_overseas_missing_and_bearish_filter(monkeypatch):
    eng = _make_db()
    td, exec_d = _seed_market(eng, mode="icepoint", include_flow_last_day=False)
    truth = {"status": "READY", "trade_date": td, "truth_hash": "th_wait", "sentiment": {"cycle": "START", "label": "修复"}}

    # 18:15 build returns WAITING_DATA because flow was missing
    w_pool = build_four_lane_pool(eng, truth, trade_date=td, persist=True, force=True)
    assert w_pool["status"] == "WAITING_DATA"

    # Later that night, capital flow finishes writing
    with eng.begin() as conn:
        for i, sc in enumerate(("600101", "600102", "600103", "002201")):
            conn.execute(
                text("INSERT INTO sm_stock_capital_flow_daily VALUES (:c,:d,:f,0,0,0,0)"),
                {"c": sc, "d": td, "f": 3.0e7 - i * 2.0e6},
            )
        for i in range(20):
            conn.execute(
                text("INSERT INTO sm_stock_capital_flow_daily VALUES (:c,:d,-10000000,0,0,0,0)"),
                {"c": f"6005{i:02d}", "d": td},
            )

    monkeypatch.setattr(
        "biz.analysis.premarket_recommend_refresh.load_market_truth",
        lambda _e, trade_date=None, auto_build=True: dict(truth),
    )
    monkeypatch.setattr(
        "biz.analysis.premarket_recommend_refresh._now_shanghai",
        lambda: datetime.fromisoformat(f"{exec_d} 08:30:00"),
    )
    monkeypatch.setattr(
        "server.engine.solo_risk_guard.evaluate_external_market_gate",
        lambda conn: {"label": "外盘缺失", "anti_nuclear": False, "items": []},
    )

    # Case A: Overseas missing -> rebuilds post_close AND explicitly reports overseas_status=MISSING
    res_miss = refresh_premarket_recommend_pool(eng, execution_date=exec_d, cutoff_time="08:30:00", persist=True)
    assert res_miss["status"] == "OK"
    assert res_miss["overseas_status"] == "MISSING"
    assert "外盘" in res_miss["overseas_note"] and "不可用" in res_miss["overseas_note"]
    assert len(res_miss["items"]) == 2  # Plan B max 2 picks per S4 track rebuilt from completed flow!

    # Case B: Overseas semiconductor plunge (-3.2%) -> excludes 电子 picks with 外盘大跌避雷
    with eng.begin() as conn:
        conn.execute(
            text("""
                INSERT INTO st_external_market_context
                (context_date, captured_at, source, symbol, display_name, price, change_pct, availability)
                VALUES (:d, :cap, 'yahoo', 'us_semiconductor', '美股半导体ETF', 240.0, -3.2, 'available')
            """),
            {"d": exec_d, "cap": f"{exec_d} 08:15:00"},
        )
    res_bear = refresh_premarket_recommend_pool(eng, execution_date=exec_d, cutoff_time="08:30:00", persist=True)
    assert res_bear["status"] == "OK"
    assert res_bear["overseas_status"] == "READY"
    kept_inds = {x["industry"] for x in res_bear["items"]}
    assert "电子" not in kept_inds
    assert any("外盘大跌避雷" in " ".join(r.get("premarket_reasons") or []) for r in res_bear["removed_items"])


def test_auction_gate_resizes_100k_plan_and_blocks_extreme_gaps():
    eng = _make_db()
    vp_base = build_operation_plan(
        {"strategy_key": "icepoint", "close": 10.0},
        signal_date="2026-12-23", buy_date="2026-12-24", sell_date="2026-12-25", rank=1,
    )
    pool_doc = {
        "schema": POOL_SCHEMA,
        "status": "READY",
        "trade_date": "2026-12-23",
        "selection_rule_version": SELECTION_RULE_VERSION,
        "verified_strategy_version": VERIFIED_STRATEGY_VERSION,
        "flat_items": [
            {"stock_code": "600101", "stock_name": "正常高开", "lane": "short_term", "close": 10.0, "verified_plan": dict(vp_base)},
            {"stock_code": "600102", "stock_name": "高开追高作废", "lane": "short_term", "close": 10.0, "verified_plan": dict(vp_base)},
            {"stock_code": "600103", "stock_name": "低开破位作废", "lane": "short_term", "close": 10.0, "verified_plan": dict(vp_base)},
        ],
    }
    confirmed = confirm_auction_pool(
        eng,
        pool_doc,
        quotes_by_code={
            "600101": {"open": 10.15, "pre_close": 10.0},  # +1.5% -> PASS
            "600102": {"open": 10.42, "pre_close": 10.0},  # +4.2% -> INVALIDATED
            "600103": {"open": 9.60, "pre_close": 10.0},   # -4.0% -> INVALIDATED
        },
        persist=False,
    )
    by_code = {x["stock_code"]: x for x in confirmed["flat_items"]}
    assert by_code["600101"]["auction_status"] == "EXECUTABLE"
    assert by_code["600101"]["verified_plan"]["stop_price"] == round(10.15 * 0.95, 2)
    assert by_code["600102"]["auction_status"] == "INVALIDATED"
    assert by_code["600103"]["auction_status"] == "INVALIDATED"


def test_isolated_dual_wallet_paper_ledger_2day_exit_and_validation_gate():
    assert UNIFIED_SIGNAL_AUTO_ORDER_FROZEN is True
    eng = _make_db()
    with eng.begin() as conn:
        for d, c1, c2, c3 in [
            ("2026-12-24", 10.10, 10.20, 10.05),  # Day 1 close (T+1 hold, MUST NOT exit)
            ("2026-12-25", 9.10, 10.50, 10.10),   # Day 2 close: 600101 hits HARD_STOP (-9.0%), 600102 & 002201 stay through Day 2
            ("2026-12-28", 9.00, 10.80, 10.10),   # Day 3 close: 002201 (+1.0% < 2%) hits TIME_CUT, 600102 hits +7.5% partial TP & stays open!
        ]:
            for sc, cl in (("600101", c1), ("600102", c2), ("600103", c2), ("002201", c3)):
                conn.execute(
                    text("INSERT INTO sm_stock_kline VALUES (:c,:d,1,0,:cl,:cl,:cl,:cl,:cl,0,100000,1e8)"),
                    {"c": sc, "d": d, "cl": cl},
                )

    pool_auc = {
        "trade_date": "2026-12-23",
        "execution_date": "2026-12-24",
        "verified_strategy_version": VERIFIED_STRATEGY_VERSION,
        "flat_items": [
            # Plan B max-2 slots (50% each on 50k): 600101 + 600102 fill both slots, 600103 & 002201 wait!
            {"stock_code": "600101", "stock_name": "主战A", "industry": "电子", "lane": "short_term", "wallet": "main", "strategy_key": "icepoint", "close": 10.0, "auction_open": 10.0, "auction_status": "EXECUTABLE", "verified_plan": {"wallet": "main", "strategy_key": "icepoint", "stop_price": 9.50}},
            {"stock_code": "600102", "stock_name": "主战B", "industry": "电子", "lane": "short_term", "wallet": "main", "strategy_key": "icepoint", "close": 10.0, "auction_open": 10.0, "auction_status": "EXECUTABLE", "verified_plan": {"wallet": "main", "strategy_key": "icepoint", "stop_price": 9.50}},
            {"stock_code": "600103", "stock_name": "主战C同业拦截", "industry": "电子", "lane": "short_term", "wallet": "main", "strategy_key": "icepoint", "close": 10.0, "auction_open": 10.0, "auction_status": "EXECUTABLE", "verified_plan": {"wallet": "main", "strategy_key": "icepoint", "stop_price": 9.50}},
            {"stock_code": "002201", "stock_name": "主线A满槽顺延", "industry": "医药生物", "lane": "mainline", "wallet": "main", "strategy_key": "domestic_mainline", "close": 10.0, "auction_open": 10.0, "auction_status": "EXECUTABLE", "verified_plan": {"wallet": "main", "strategy_key": "domestic_mainline", "stop_price": 9.50}},
        ],
    }
    caps_ver = {"effective_position_cap_pct": 100, "effective_single_cap_pct": 50.0}
    seed_paper_minutes(eng, {
        ("600101", "2026-12-24"): (10, [10, 10.10]), ("600102", "2026-12-24"): (10, [10, 10.20]),
        ("600101", "2026-12-25"): (10.10, [9.15, 9.10]), ("600102", "2026-12-25"): (10.20, [10.50]),
        ("600102", "2026-12-28"): (10.50, [10.80]),
    })
    s_auc = freeze_paper(
        eng,
        market_truth={"trade_date": "2026-12-23", "applicable_trade_date": "2026-12-24"},
        action_pool=pool_auc,
        effective_caps=caps_ver,
        mode="auction",
    )
    assert s_auc["open_positions_count"] == 0
    open_codes = {p["stock_code"] for p in s_auc["pending_orders"]}
    assert open_codes == {"600101", "600102"}
    assert "600103" not in open_codes and "002201" not in open_codes  # Max 2 slots enforced!
    assert s_auc["verified_validation_target_days"] == 20

    # Day 1 18:15 review: T+1 hold, MUST NOT close any position
    s_d1 = sync_unified_paper_ledger(
        eng,
        market_truth={"trade_date": "2026-12-24", "applicable_trade_date": "2026-12-25"},
        action_pool={"trade_date": "2026-12-24", "verified_strategy_version": VERIFIED_STRATEGY_VERSION, "flat_items": []},
        effective_caps=caps_ver,
        mode="review",
    )
    assert s_d1["open_positions_count"] == 2
    assert sum(1 for p in s_d1["open_positions"] if p.get("wallet") == "main") == 2
    assert 90.0 <= s_d1["wallet_usage"]["main_pct"] <= 100
    assert s_d1["closed_trades_count"] == 0
    assert s_d1["verified_validation_days"] == 1

    # Day 2 18:15 review: 600101 hits HARD_STOP; 600102 stays open
    freeze_paper(eng, market_truth={"trade_date": "2026-12-24"},
                 action_pool={"execution_date": "2026-12-25", "flat_items": []}, effective_caps=caps_ver)
    s_d2 = sync_unified_paper_ledger(
        eng,
        market_truth={"trade_date": "2026-12-25", "applicable_trade_date": "2026-12-28"},
        action_pool={"trade_date": "2026-12-25", "verified_strategy_version": VERIFIED_STRATEGY_VERSION, "flat_items": []},
        effective_caps=caps_ver,
        mode="review",
    )
    assert s_d2["open_positions_count"] == 1
    assert s_d2["closed_trades_count"] == 1
    assert s_d2["recent_closed_trades"][0]["stock_code"] == "600101"
    assert s_d2["recent_closed_trades"][0]["exit_reason"] == "HARD_STOP"
    assert s_d2["verified_validation_days"] == 2

    # Day 3 18:15 review: 600102 (+8%) takes 50% partial & raises stop to BE!
    freeze_paper(eng, market_truth={"trade_date": "2026-12-25"},
                 action_pool={"execution_date": "2026-12-28", "flat_items": []}, effective_caps=caps_ver)
    s_d3 = sync_unified_paper_ledger(
        eng,
        market_truth={"trade_date": "2026-12-28", "applicable_trade_date": "2026-12-29"},
        action_pool={"trade_date": "2026-12-28", "verified_strategy_version": VERIFIED_STRATEGY_VERSION, "flat_items": []},
        effective_caps=caps_ver,
        mode="review",
    )
    assert s_d3["open_positions_count"] == 1
    assert s_d3["open_positions"][0]["stock_code"] == "600102"
    assert s_d3["open_positions"][0]["partial_taken"] is True
    reasons = {t["stock_code"]: t["exit_reason"] for t in s_d3["recent_closed_trades"]}
    assert reasons["600101"] == "HARD_STOP"
    assert s_d3["verified_validation_days"] == 3


def test_auto_weight_evolution_frozen_and_premarket_external_retry(monkeypatch):
    # 1. Auto weight evolution is strictly frozen at 1.0x (including replay of pre-freeze evaluated day)
    assert AUTO_WEIGHT_EVOLUTION_FROZEN is True
    eng = _make_db()
    assert all(v == 1.0 for v in get_active_lane_weights(eng).values())
    evo = evaluate_and_evolve_daily(eng, trade_date="2026-12-25", persist=False)
    assert evo["auto_weight_evolution_frozen"] is True
    assert all(v == 1.0 for v in evo["lane_weights"].values())

    # Pre-freeze already-evaluated cached state must also lock to 1.0x on idempotent replay
    _kv_write(
        eng,
        "_strategy_evolution_state",
        {
            "schema": "probiga.strategy-evolution.v1",
            "trade_date": "2026-12-25",
            "lane_weights": {"short_term": 1.15, "swing": 0.88, "main_wave": 1.0, "mainline": 0.92},
            "pitfall_tags": [{"tag": "高位放量", "score_penalty": -3.0}],
            "by_date": {"2026-12-25": {"evaluated": True}},
        },
        updated_by="pre_freeze_test",
    )
    evo_replay = evaluate_and_evolve_daily(eng, trade_date="2026-12-25", persist=False)
    assert evo_replay["auto_weight_evolution_frozen"] is True
    assert evo_replay["verified_strategy_version"] == VERIFIED_STRATEGY_VERSION
    assert all(v == 1.0 for v in evo_replay["lane_weights"].values())
    assert evo_replay["pitfall_tags"][0]["score_penalty"] == 0.0

    # 2. Premarket external capture retries transient source drop up to 3 attempts
    from tools import refresh_external_market_context as ext_mod
    from biz.market_context import external_market as ext_pkg
    from biz.market_context.external_market import EXTERNAL_MARKET_SYMBOLS

    with eng.begin() as conn:
        conn.execute(text("INSERT INTO si_trade_calendar VALUES ('2026-12-28', 1)"))
    monkeypatch.setattr(ext_mod, "time", type("T", (), {"sleep": staticmethod(lambda _s: None)}))
    monkeypatch.setattr(ext_pkg, "ensure_external_market_table", lambda _e: None)
    ts = iter([
        datetime(2026, 12, 28, 8, 15, 0),   # started
        datetime(2026, 12, 28, 8, 15, 3),   # sleep guard after try 0
        datetime(2026, 12, 28, 8, 15, 7),   # try 1 now_try
        datetime(2026, 12, 28, 8, 15, 9),   # observed_at
        datetime(2026, 12, 28, 8, 15, 10),  # stored_at
    ])
    monkeypatch.setattr(ext_mod, "_now_shanghai", lambda: next(ts))
    missing = [sym for sym, _ in EXTERNAL_MARKET_SYMBOLS if sym != "us_semiconductor"]

    calls = {"n": 0}
    def flaky_fetch(*, as_of):
        calls["n"] += 1
        if calls["n"] == 1:
            raise TimeoutError("transient network drop")
        return {
            "snapshot_id": "retry-snap-1",
            "context_date": as_of.date().isoformat(),
            "captured_at": as_of,
            "items": [
                {
                    "symbol": "us_semiconductor", "display_name": "美股半导体ETF",
                    "source": "yahoo", "price": 260.0, "change_pct": 2.4,
                    "previous_close": 253.9, "market_time": "2026-12-28T05:00:00",
                    "availability": "available",
                },
                *[{"symbol": s, "source": "external.unavailable", "availability": "missing"} for s in missing],
            ],
            "external_market_data_quality": "WATCH",
            "external_market_status": "SUPPORT",
            "external_market_score": 60.0,
            "available_count": 1,
            "expected_count": len(EXTERNAL_MARKET_SYMBOLS),
            "missing_symbols": missing,
            "source_warnings": [],
            "acquisition_status": "PARTIAL",
        }

    monkeypatch.setattr(ext_mod, "fetch_external_market_snapshot", flaky_fetch)
    receipt = ext_mod._capture_premarket_external_snapshot(eng)
    assert calls["n"] == 2
    assert receipt["status"] == "COMPLETE"
    assert receipt["automatic_real_order_submission"] is False


def test_windows_primary_scheduler_role_isolation(monkeypatch):
    """Primary scheduler on Windows runs ONLY non-QMT server tasks and never overlaps with qmt_windows_edge."""
    from server.api import scheduler_runtime as sr

    primary_task = {
        "id": 147,
        "task_name": "18:15 统一盘后复盘与明日计划推送",
        "task_type": "battle_chain_review",
        "script_path": "tools/run_battle_chain.py",
    }
    qmt_task = {
        "id": 111,
        "task_name": "国金QMT本地缓存股票日线发布",
        "task_type": "qmt_stock_daily_canonical",
        "script_path": "tools/import_qmt_datadir_daily.py",
    }

    monkeypatch.setattr(sr.os, "name", "nt")
    # 1. Unconfigured Windows stays fail-closed
    monkeypatch.delenv("PROBIGA_SCHEDULER_EXECUTOR_ROLE", raising=False)
    assert sr._scheduler_executor_role("standalone") == "unclassified_scheduler"

    # 2. Explicit QMT Windows edge owns ONLY QMT tasks
    monkeypatch.setenv("PROBIGA_SCHEDULER_EXECUTOR_ROLE", "qmt_windows_edge")
    assert sr._scheduler_executor_role("standalone") == "qmt_windows_edge"
    assert sr._should_skip_task_for_host(qmt_task) is False
    assert sr._should_skip_task_for_host(primary_task) is True

    # 3. Explicit Windows primary server role owns ONLY primary non-QMT tasks
    monkeypatch.setenv("PROBIGA_SCHEDULER_EXECUTOR_ROLE", "linux_standalone")
    assert sr._scheduler_executor_role("standalone") == "linux_standalone"
    assert sr._should_skip_task_for_host(primary_task) is False
    assert sr._should_skip_task_for_host(qmt_task) is True


def test_cross_surface_consistency_regime_living_pool_holdings_wecom_and_legacy_archive(monkeypatch):
    """All surfaces (cockpit, living-pool, WeCom, paper ledger) share one verified truth with zero legacy residue."""
    from server.common.battle_chain_delivery import render_battle_chain_markdown
    from server.engine import strategy_evolution as se
    from server.engine.verified_strategy import decision_summary

    # 1. decision_summary emits aligned regime_label across every branch
    d_cash = decision_summary(status="READY", counts={"icepoint": 0, "domestic_mainline": 0, "resonance": 0}, plan_reasons=[])
    assert d_cash["regime_label"] == "纯股空仓防守" and "ICE" not in d_cash["regime_label"]
    d_ice = decision_summary(status="READY", counts={"icepoint": 2, "domestic_mainline": 0, "resonance": 0}, plan_reasons=[])
    assert d_ice["regime_label"] == "冰点承接开放"
    d_ml = decision_summary(status="READY", counts={"icepoint": 0, "domestic_mainline": 2, "resonance": 0}, plan_reasons=[])
    assert d_ml["regime_label"] == "🔥 S级重拳就绪 · 待09:26确认"
    d_crash = decision_summary(status="READY", counts={"icepoint": 0, "domestic_mainline": 0, "resonance": 0}, plan_reasons=[], crash_lock=True)
    assert d_crash["regime_label"] == "暴跌熔断停买"

    # 2. WeCom markdown uses verified decision banner instead of legacy ICE label
    mt_legacy = {
        "trade_date": "2026-12-25",
        "applicable_trade_date": "2026-12-28",
        "sentiment": {"cycle": "ICE", "label": "冰点试错期"},
        "no_trade_gate": {"light": "YELLOW", "headline": "【冰点试错】极端冰点仅开放冰点首启低吸"},
        "metrics": {"up_coverage_pct": 33.4, "return_median_pct": -0.7, "limit_up_count": 37, "limit_down_count": 75, "total_amount_yi": 13100},
        "action_policy": {"action_level": "WATCH_ONLY", "action_label": "空仓等待", "position_cap_pct": 0, "single_stock_cap_pct": 0},
    }
    pool_verified = {
        "status": "READY",
        "edition": "post_close",
        "verified_strategy_version": VERIFIED_STRATEGY_VERSION,
        "decision": d_cash,
        "action_policy": {"action_level": "WATCH_ONLY", "action_label": "空仓等待", "position_cap_pct": 0, "single_stock_cap_pct": 0},
        "flat_items": [],
        "lanes": {k: [] for k in LANE_ORDER},
    }
    md = render_battle_chain_markdown("review", market_truth=mt_legacy, action_pool=pool_verified)["markdown"]
    assert "空仓等待" in md
    assert "冰点试错期" not in md
    assert "空仓" in md

    # 3. Living Pool ignores pre-upgrade prev_pool_items and mirrors cockpit holdings_guard verbatim
    eng = _make_db()
    with eng.begin() as conn:
        conn.execute(text("CREATE TABLE sm_stock_current (stock_code VARCHAR(16), short_name VARCHAR(64), price REAL, change_pct REAL)"))
        conn.execute(text("CREATE TABLE st_user_portfolio (stock_code VARCHAR(16), short_name VARCHAR(64), shares INT, cost_price REAL, position_date VARCHAR(10))"))
        conn.execute(text("CREATE TABLE st_trade_flow (id INTEGER PRIMARY KEY AUTOINCREMENT, stock_code VARCHAR(16), short_name VARCHAR(64), trans_type VARCHAR(16), price REAL, shares INT, trans_date VARCHAR(10), trans_time VARCHAR(16))"))
        conn.execute(text("INSERT INTO st_user_portfolio VALUES ('600152', '维科技术', 3000, 6.31, '2026-12-24')"))
        # 588000 intentionally absent from st_user_portfolio (GUOJIN_REAL only) to reproduce live mismatch
    # Seed legacy 2026-12-24 pool (NO verified_strategy_version) containing deleted 首板接力 stock 002232
    _kv_write(eng, ACTION_POOL_KEY, {
        "schema": POOL_SCHEMA,
        "by_date": {
            "2026-12-24": {
                "post_close": {
                    "flat_items": [{"stock_code": "002232", "stock_name": "启明信息", "lane": "short_term", "close": 21.0, "role": "中盘首板接力"}],
                }
            },
            "2026-12-25": {"post_close": pool_verified},
        },
    })
    fake_cockpit = {
        "close_trade_date": "2026-12-25",
        "applicable_trade_date": "2026-12-28",
        "market": {"cycle": "空仓等待", "light": "YELLOW", "headline": d_cash["headline"], "breadth_pct": 33.4},
        "action_policy": pool_verified["action_policy"],
        "effective_position_cap_pct": 0,
        "effective_single_cap_pct": 0,
        "playbooks": {"dragons": [], "pullbacks": []},
        "unified_paper_ledger": {"open_positions": [], "verified_validation_label": "0/20", "verified_validation_days": 0, "verified_validation_target_days": 20},
        "unified_truth": {"action_pool": pool_verified, "market_truth": mt_legacy},
        "daily_playbook": {"scenarios": [], "real_holdings_diagnosis": []},
        "holdings_guard": {
            "items": [
                {
                    "stock_code": "600152", "stock_name": "维科技术", "industry": "电池", "close": 7.07, "change_pct": 9.95,
                    "ma5": 6.42, "ma10": 6.18, "severity": "safe", "state": "HOLD_ACCELERATE", "verdict": "HOLD",
                    "label": "主升加速 · 锁仓", "action": "连板封死继续锁仓不乱做T；次日不板或炸板回封无力果断兑现。",
                },
                {
                    "stock_code": "588000", "stock_name": "科创50ETF华夏", "industry": "ETF", "source": "GUOJIN_REAL",
                    "qty": 600, "cost_price": 1.32, "close": 1.00, "change_pct": -0.5,
                    "ma5": 1.01, "ma10": 1.03, "severity": "danger", "state": "RISK_DEAD_HOLD", "verdict": "EXIT_STOP",
                    "label": "🔴 硬止损红线 (-24.24%)", "action": "单票深亏已破 -8% 硬红线（EXIT_STOP），严禁补仓死扛。",
                },
            ]
        },
    }
    monkeypatch.setattr("server.engine.solo_cockpit.build_solo_cockpit", lambda *a, **kw: fake_cockpit)
    monkeypatch.setattr(se, "evaluate_and_evolve_daily", lambda *a, **kw: {"pitfall_tags": {}})
    lp = se.build_living_pool(eng, requested_date="2026-12-25")
    assert lp["market_summary"]["cycle"] == "纯股空仓防守"
    assert [x["stock_code"] for x in lp["items"] if x["stage"] == "track"] == []  # 002232 filtered out!
    by_code = {x["stock_code"]: x for x in lp["items"]}
    assert by_code["600152"]["action_label"] == "主升加速 · 锁仓"
    assert "连板封死" in by_code["600152"]["action_text"]
    assert by_code["588000"]["action_type"] == "warn"
    assert by_code["588000"]["price"] == 1.0

    # 4. Paper ledger cleanly & reversibly archives legacy pre-upgrade positions on dual-wallet transition
    eng_p = _make_db()
    td_p, _ = _seed_market(eng_p, mode="routine", include_flow_last_day=True)
    from server.engine.solo_risk_guard import KEY_UNIFIED_PAPER_LEDGER
    _kv_write(eng_p, KEY_UNIFIED_PAPER_LEDGER, {
        "schema": "probiga.unified-four-lane-paper-ledger.v1",
        "initial_capital": 100000.0,
        "cash": 65000.0,
        "nav": 0.995,
        "peak_nav": 1.01,
        "max_drawdown_pct": 1.48,
        "open_positions": [
            {"stock_code": "601330", "stock_name": "绿色动力", "lane": "swing", "entry_date": "2026-12-19", "entry_price": 8.0, "shares": 1000, "entry_mode": "auction_0926"},
        ],
        "closed_trades": [],
        "equity_curve": [],
    })
    seed_paper_minutes(eng_p, {("601330", td_p): (8, [8])})
    res_p = sync_unified_paper_ledger(
        eng_p,
        market_truth={"trade_date": td_p, "no_trade_gate": {"no_trade": True}, "metrics": {"return_median_pct": -0.5}},
        action_pool={"trade_date": td_p, "verified_strategy_version": VERIFIED_STRATEGY_VERSION, "flat_items": []},
        effective_caps={"effective_position_cap_pct": 0, "effective_single_cap_pct": 0},
        mode="review",
    )
    assert res_p["open_positions_count"] == 1 and res_p["open_positions"][0]["inherited"]
    assert res_p["initial_capital"] == 73000.0
    assert res_p["cash"] == 65000.0
    assert res_p["nav"] == 1.0
    assert res_p["max_drawdown_pct"] == 0.0
    raw_ledger = _kv_read(eng_p, KEY_UNIFIED_PAPER_LEDGER)
    assert len(raw_ledger["legacy_archived_positions"]) == 1
    assert raw_ledger["legacy_archived_positions"][0]["stock_code"] == "601330"
    assert raw_ledger["legacy_pre_verified_snapshot"]["cash"] == 65000.0


def test_etf_trend_wallet_and_hotspot_cluster_news_radar():
    from server.common.battle_chain_delivery import render_battle_chain_markdown
    from server.engine.verified_strategy import (
        ETF_TREND_BUDGET_YUAN,
        ETF_TREND_MAX_WEIGHT,
        attach_domestic_news_to_radar,
        compute_etf_trend_wallet,
        compute_hotspot_cluster_radar,
    )

    eng = _make_db()
    days = _trading_days(65, start=date(2026, 9, 1))
    td = days[-1]
    with eng.begin() as conn:
        conn.execute(text("""
            CREATE TABLE sm_etf_kline (
                etf_code VARCHAR(16), short_name VARCHAR(64), trade_date VARCHAR(10),
                k_type INT, adjust_type INT, open REAL, close REAL, high REAL, low REAL,
                volume REAL, amount REAL, change_pct REAL
            )
        """))
        conn.execute(text("CREATE TABLE si_concept_code_ths (index_code VARCHAR(16), concept_code VARCHAR(16), name VARCHAR(64))"))
        conn.execute(text("CREATE TABLE si_concept_constituent_ths (query_type VARCHAR(16), query_key VARCHAR(16), stock_code VARCHAR(16))"))

        # 1. Seed 4 ETFs: 511010 (tiny vol bond) + 512890 (low vol) + 518880 (med vol) + 513100 (high vol)
        etf_specs = [
            ("511010", "国债ETF", 140.0, 0.04),
            ("512890", "红利低波ETF", 1.25, 0.55),
            ("518880", "黄金ETF", 7.40, 1.10),
            ("513100", "纳指ETF", 2.25, 1.50),
        ]
        for code, name, base_px, amp in etf_specs:
            px = base_px
            for i, d in enumerate(days):
                chg = amp if i % 2 == 0 else -amp * 0.85
                px = round(px * (1.0 + chg / 100.0), 4)
                conn.execute(
                    text("INSERT INTO sm_etf_kline VALUES (:c,:n,:d,1,0,:p,:p,:p,:p,100000,1e8,:chg)"),
                    {"c": code, "n": name, "d": d, "p": px, "chg": chg},
                )

        # 2. Seed THS concept with 10 members (sector median negative, but 2 ZT + 3 strong inflow leaders!)
        conn.execute(text("INSERT INTO si_concept_code_ths VALUES ('886001', '300001', '量子科技')"))
        conn.execute(text("INSERT INTO si_concept_code_ths VALUES ('886002', '300002', '数字货币')"))
        for i in range(10):
            sc = f"6009{i:02d}"
            conn.execute(text("INSERT INTO si_concept_constituent_ths VALUES ('index_code', '886001', :c)"), {"c": sc})
            conn.execute(text("INSERT INTO si_concept_constituent_ths VALUES ('index_code', '886002', :c)"), {"c": sc})
            conn.execute(text("INSERT INTO si_concept_constituent_ths VALUES ('index_code', '886109', :c)"), {"c": sc})

        # 3. Seed domestic news flashes: one pre-cutoff (included) and one post-cutoff (MUST NOT leak!)
        conn.execute(
            text("INSERT INTO st_news_flash (title, content, publish_time, level, stocks) VALUES (:t,:c,:pt,'1','')"),
            {"t": "北京十五五金融规划：探索量子技术在金融领域应用", "c": "详情", "pt": f"{td} 19:30:00"},
        )
        conn.execute(
            text("INSERT INTO st_news_flash (title, content, publish_time, level, stocks) VALUES (:t,:c,:pt,'1','')"),
            {"t": "未来泄漏新闻：量子突发大消息", "c": "详情", "pt": "2099-01-01 10:00:00"},
        )

    # Default Plan B pure-stock mode disables ETF wallet (0 budget), while explicit budget still computes Risk-Parity
    etf_default = compute_etf_trend_wallet(eng, td)
    assert etf_default["status"] == "DISABLED_PURE_STOCK" and etf_default["budget_yuan"] == 0.0
    etf_w = compute_etf_trend_wallet(eng, td, budget_yuan=15_000.0)
    assert etf_w["status"] == "READY"
    assert etf_w["budget_yuan"] == 15_000.0
    assert len(etf_w["items"]) == 4
    by_etf = {x["etf_code"]: x for x in etf_w["items"]}
    # Bond cap <= 55% prevents single-asset domination & leaves meaningful budget for 红利/黄金/纳指
    assert by_etf["511010"]["weight_pct"] <= ETF_TREND_MAX_WEIGHT * 100.0 + 0.1
    assert abs(sum(x["weight_pct"] for x in etf_w["items"]) - 100.0) <= 0.4
    # At 15k budget, 511010 (1 lot ~14k > 8.25k target) cleanly holds cash ballast while 3 affordable ETFs buy exact lots
    assert by_etf["511010"]["shares"] == 0 and "暂留底仓现金" in by_etf["511010"]["instruction"]
    assert all(by_etf[c]["shares"] % 100 == 0 and by_etf[c]["shares"] > 0 for c in ("512890", "518880", "513100"))
    assert etf_w["est_total_yuan"] <= 15_000.0
    # At 30k custom budget, all 4 ETFs including 511010 buy integer lots
    etf_w30 = compute_etf_trend_wallet(eng, td, budget_yuan=30_000.0)
    assert all(x["shares"] % 100 == 0 and x["shares"] > 0 for x in etf_w30["items"])

    # Verify extreme local hotspot cluster detection + dedup + strictly causal domestic news
    rows_s0 = []
    for i in range(10):
        sc = f"6009{i:02d}"
        if i < 2:
            chg, mf, amt = 10.0, 4.0e8 - i * 5e7, 1.5e9
        elif i == 2:
            chg, mf, amt = 5.5, 2.0e8, 1.2e9
        else:
            chg, mf, amt = -2.5, -3.0e7, 2.0e8
        rows_s0.append({
            "stock_code": sc, "name": f"量子股{i}", "industry": "计算机", "is_main": True,
            "change_pct": chg, "main_net_inflow": mf, "amount": amt,
        })
    s0 = pd.DataFrame(rows_s0).set_index("stock_code")
    clusters = compute_hotspot_cluster_radar(eng, s0, td)
    assert len(clusters) == 1  # 数字货币 shares identical top-3 leaders and merges into related_tags!
    c0 = clusters[0]
    assert c0["median_change_pct"] < 0
    assert c0["zt_count"] == 2
    assert c0["strong_count"] == 3
    assert len(c0["related_tags"]) == 1
    assert {c0["concept_name"], *c0["related_tags"]} == {"量子科技", "数字货币"}
    for forbidden in ("entry_price", "limit_price", "stop_price", "buy_instruction"):
        assert forbidden not in c0

    radar = attach_domestic_news_to_radar(
        eng,
        {"active": True, "sectors": [], "hot_clusters": clusters, "label": "🔥 局部情绪抱团"},
        td,
        cutoff_at=f"{td} 23:59:59",
    )
    assert len(radar["hot_clusters"][0]["news"]) == 1
    assert "十五五" in radar["hot_clusters"][0]["news"][0]["title"]
    assert all("未来泄漏" not in n["title"] for n in radar["hot_clusters"][0]["news"])
    assert all("未来泄漏" not in n["title"] for n in radar["domestic_news_highlights"])

    # Verify WeCom markdown renders both the 30% ETF wallet & hotspot radar warning cleanly
    md = render_battle_chain_markdown(
        "review",
        market_truth={"trade_date": td, "applicable_trade_date": td},
        action_pool={
            "status": "READY",
            "edition": "post_close",
            "verified_strategy_version": VERIFIED_STRATEGY_VERSION,
            "decision": {"status": "CASH", "light": "YELLOW", "regime_label": "空仓等待", "headline": "⚪ 今天股票空仓"},
            "etf_trend_wallet": etf_w,
            "mainline_radar": radar,
            "flat_items": [],
            "lanes": {k: [] for k in LANE_ORDER},
        },
    )["markdown"]
    assert "稳健趋势ETF底仓" in md
    assert "红利低波ETF" in md
    assert "量子科技" in md or "数字货币" in md
    assert "大面率35.7%" in md


def test_living_pool_modal_does_not_swallow_delegated_button_clicks():
    from pathlib import Path

    js = Path("server/static/js/strategy-today.js").read_text(encoding="utf-8")
    assert 'class="lp-modal' in js
    # Delegated container click handler handles [data-lp-submit-trade]/[data-lp-close-modal];
    # inline event.stopPropagation() on .lp-modal swallows every modal button click.
    assert 'lp-modal" style="width:580px" onclick="event.stopPropagation()"' not in js
    assert 'lp-modal sm" onclick="event.stopPropagation()"' not in js
    assert 'if (btn.classList.contains(\'lp-mask\') && e.target !== btn) return;' in js


def test_unified_market_view_and_champion_selection_coherence():
    """Regression: market view, caps, overseas warnings, and verified S+A two-tier selection stay 100% coherent."""
    from server.engine.verified_strategy import (
        FIRST_DIP_MAX_DT_CNT,
        FIRST_DIP_MIN_YZT_RET_PCT,
        FIRST_DIP_WEIGHT_PCT,
        S_TIER_MIN_CF5_RATIO_PCT,
        S_TIER_WEIGHT_PCT,
        VERIFIED_STRATEGY_VERSION,
        decision_summary,
        verified_action_policy,
    )
    from server.common.battle_chain_delivery import (
        _align_truth_with_verified_pool,
        _attach_overseas_warnings_to_pool,
        build_cash_strategy,
        render_battle_chain_markdown,
    )

    assert S_TIER_WEIGHT_PCT == 60.0 and S_TIER_MIN_CF5_RATIO_PCT == 8.0
    assert FIRST_DIP_WEIGHT_PCT == 20.0 and FIRST_DIP_MAX_DT_CNT == 15 and FIRST_DIP_MIN_YZT_RET_PCT == 1.5

    # 1. Single S-tier mainline candidate on weak market -> YELLOW conditional light, exact 60% cap (3w)
    dec = decision_summary(
        status="READY",
        counts={"icepoint": 0, "domestic_mainline": 1, "resonance": 0, "first_dip": 0},
        plan_reasons=[
            "🔥 S级重拳出击（计算机）：5日主力净流入≥8% + 1分钟主动领涨，单笔≤60%(3万)，明早 09:26 全市场红开 50%~85% 确认",
            "首阴低吸情绪门未开（今日跌停 48 只 / 昨涨停均涨 -0.8%）",
        ],
        ew_above_ma20=False,
    )
    assert dec["light"] == "YELLOW"
    assert "大盘20日线下弱市" in dec["headline"]
    assert "S级重拳" in dec["headline"]
    pol = verified_action_policy({"domestic_mainline": 1}, dec)
    assert pol["position_cap_pct"] == 60
    assert pol["single_stock_cap_pct"] == 60.0

    # Combined S-tier (60%) + A-tier first_dip (20%) -> 80% total cap, 60% single cap, clear S+A headline
    dec_sa = decision_summary(
        status="READY",
        counts={"icepoint": 0, "domestic_mainline": 1, "resonance": 0, "first_dip": 1},
        plan_reasons=[],
        ew_above_ma20=True,
    )
    assert dec_sa["light"] == "GREEN"
    assert "S级重拳" in dec_sa["headline"] and "A级" in dec_sa["headline"] and "严禁补仓" in dec_sa["headline"]
    pol_sa = verified_action_policy({"domestic_mainline": 1, "first_dip": 1}, dec_sa)
    assert pol_sa["position_cap_pct"] == 80 and pol_sa["single_stock_cap_pct"] == 60.0

    # Pure A-tier first_dip only -> 20% single cap, 20% (1 pick) / 40% (2 picks) total cap
    dec_a = decision_summary(status="READY", counts={"first_dip": 2}, plan_reasons=[])
    pol_a = verified_action_policy({"first_dip": 2}, dec_a)
    assert pol_a["position_cap_pct"] == 40 and pol_a["single_stock_cap_pct"] == 20.0

    # 2. _align_truth_with_verified_pool replaces legacy bear <=10%/ETF reasons & frozen mainline
    truth = {
        "trade_date": "2026-12-30",
        "applicable_trade_date": "2026-12-31",
        "mainlines": [],
        "mainline_summary": "今日无明确主线（当日概念数据未更新）",
        "metrics": {"up_coverage_pct": 25.0, "return_median_pct": -1.79, "non_st_limit_up_count": 42, "non_st_limit_down_count": 48, "limit_up_count": 57, "limit_down_count": 92, "max_boards": 3, "prev_zt_avg_chg_pct": -0.76, "total_amount_yi": 12483.3},
        "style_switch_facts": {"rotation_chaos": True, "rotation_label": "电风扇轮动 · 当前无主线"},
        "no_trade_gate": {
            "light": "RED",
            "reasons": ["大盘处于20日线下方，个股仓位压至 ≤10%，主仓建议切防御ETF/现金"],
            "frozen_lanes": ["mainline"],
        },
        "action_policy": {"action_level": "WATCH_ONLY", "position_cap_pct": 10},
    }
    pool = {
        "status": "READY",
        "edition": "post_close",
        "verified_strategy_version": VERIFIED_STRATEGY_VERSION,
        "decision": dec,
        "action_policy": pol,
        "active_styles": ["mainline"],
        "dormant_styles": ["short_term", "swing", "main_wave"],
        "mainline_radar": {"sectors": [{"industry": "计算机", "core_count": 5}], "hot_clusters": [{"concept_name": "钠离子电池", "zt_count": 5}]},
        "dropped_followers": [{"stock_code": "000948", "stock_name": "南天信息", "drive_label": "🟡 跟风涨"}],
        "flat_items": [{"stock_code": "000938", "stock_name": "紫光股份", "industry": "计算机", "close": 25.36, "change_pct": 4.5, "verified_plan": {"strategy_label": "国内主线", "tier_badge": "🔥 S级重拳出击", "slot_weight_pct": 60}}],
        "lanes": {"mainline": [], "short_term": [], "swing": [], "main_wave": []},
    }
    caps = {"effective_position_cap_pct": 60, "effective_single_cap_pct": 60, "binding_source": "action_policy", "binding_label": "国内主线"}
    _align_truth_with_verified_pool(truth, pool, caps)
    assert all("防御ETF" not in r for r in truth["no_trade_gate"]["reasons"])
    assert "mainline" in truth["no_trade_gate"]["allowed_lanes"]
    assert "计算机" in truth["mainline_summary"]
    assert "当前无主线" not in truth["style_switch_facts"]["rotation_label"]

    # 3. Overseas warnings map accurately (AI算力 -> 计算机, NOT 新能源车 -> 计算机)
    glob_pan = {
        "signals": [
            {"name": "美股半导体ETF", "change_pct": -1.85, "direction": "BEARISH", "a_share_sectors": ["半导体", "AI算力"]},
            {"name": "美股汽车ETF", "change_pct": -1.52, "direction": "BEARISH", "a_share_sectors": ["新能源车", "智能驾驶"]},
        ]
    }
    _attach_overseas_warnings_to_pool(pool, glob_pan)
    warn = pool["flat_items"][0].get("overseas_warning") or ""
    assert "美股半导体ETF" in warn
    assert "美股汽车ETF" not in warn

    # 4. Rendered markdown shows no duplicate yellow emoji, exact 60% conditional cap, dropped follower, and overseas warning
    md = render_battle_chain_markdown("review", market_truth=truth, action_pool=pool)["markdown"]
    assert "🟡 **🟡" not in md
    assert "条件预备（09:26达标才执行≤60%/单票≤60%" in md
    assert "非ST涨/跌停 `42/48`" in md
    assert "000948南天信息" in md
    assert "美股半导体ETF" in md
    assert "S级重拳出击" in md




