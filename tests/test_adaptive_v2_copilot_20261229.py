# -*- coding: utf-8 -*-
"""Focused regression tests for adaptive-v2-20261229 engine, dynamic structural exits & live AI copilot."""
from __future__ import annotations

from tests.test_unified_paper_causality import freeze_paper, review, seed_paper_minutes

from datetime import date, timedelta

from sqlalchemy import create_engine, text

from server.engine import ai_copilot
from server.engine.solo_risk_guard import (
    evaluate_account_drawdown_governor,
    sync_unified_paper_ledger,
)
from server.engine.strategy_four_lanes import POOL_SCHEMA, confirm_auction_pool
from server.engine.verified_strategy import (
    ACCOUNT_CAPITAL_YUAN,
    VERIFIED_STRATEGY_VERSION,
    WALLETS,
    build_operation_plan,
    build_post_close_plan,
)


def _mem_db():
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
            CREATE TABLE st_strategy_center_config (
                strategy_key VARCHAR(128) PRIMARY KEY, enabled INT DEFAULT 0, base_weight REAL DEFAULT 0,
                config_json TEXT, version INT DEFAULT 1, updated_by VARCHAR(64), updated_at VARCHAR(32)
            )
        """))
    return eng


def _trading_days(n: int = 28) -> list[str]:
    out: list[str] = []
    cur = date(2026, 11, 2)
    while len(out) < n:
        if cur.weekday() < 5:
            out.append(cur.isoformat())
        cur += timedelta(days=1)
    return out


def test_icepoint_day1_crash_guard_blocks_waterfall_and_allows_day2_flush():
    days = _trading_days(26)
    td = days[24]

    def _run(prev_day_up_pct: float) -> dict:
        eng = _mem_db()
        with eng.begin() as conn:
            for d in days:
                conn.execute(text("INSERT INTO si_trade_calendar VALUES (:d, 1)"), {"d": d})
            stocks = [("600101", "逆势核心", "电子", True)] + [(f"6005{i:02d}", f"普股{i}", "机械设备", False) for i in range(19)]
            for sc, nm, ind, _ in stocks:
                conn.execute(text("INSERT INTO sm_stock_snapshot VALUES (:c,:n,:ind,10,10,10,0,3e8,3.0,20,1e10,0)"), {"c": sc, "n": nm, "ind": ind})
            prev_up_cnt = int(round(len(stocks) * prev_day_up_pct / 100.0))
            for idx, d in enumerate(days[:25]):
                for s_i, (sc, nm, ind, is_c) in enumerate(stocks):
                    if idx < 23:
                        pct = 0.2
                    elif idx == 23:
                        pct = 1.2 if s_i < prev_up_cnt else -1.5
                    else:
                        pct = 2.0 if is_c else -2.5
                    pre = 10.0 if idx == 0 else conn.execute(
                        text("SELECT close FROM sm_stock_kline WHERE stock_code=:c AND trade_date=:d"),
                        {"c": sc, "d": days[idx - 1]},
                    ).scalar()
                    cl = round(float(pre) * (1.0 + pct / 100.0), 4)
                    conn.execute(
                        text("INSERT INTO sm_stock_kline VALUES (:c,:d,1,0,:op,:hi,:lo,:cl,:pre,:pct,1000000,300000000)"),
                        {"c": sc, "d": d, "op": pre, "hi": max(pre, cl), "lo": min(pre, cl), "cl": cl, "pre": pre, "pct": pct},
                    )
                    conn.execute(
                        text("INSERT INTO sm_stock_capital_flow_daily VALUES (:c,:d,:f,0,0,0,0)"),
                        {"c": sc, "d": d, "f": 2.5e7 if is_c else -1.0e7},
                    )
        return build_post_close_plan(eng, td)

    # Prior day strong (70% red) -> Day-1 sudden smash MUST be blocked by Day-1 crash guard
    p_day1 = _run(70.0)
    assert p_day1["market"]["icepoint_on"] is False
    assert p_day1["candidates"]["icepoint"] == []

    # Prior day already weak (25% red) -> Day-2 continuous flush triggers icepoint cleanly
    p_day2 = _run(25.0)
    assert p_day2["market"]["icepoint_on"] is True
    assert len(p_day2["candidates"]["icepoint"]) == 1
    assert p_day2["candidates"]["icepoint"][0]["stock_code"] == "600101"


def test_domestic_mainline_selection_and_0926_market_open_red_gate():
    days = _trading_days(26)
    td = days[24]
    eng = _mem_db()
    with eng.begin() as conn:
        for d in days:
            conn.execute(text("INSERT INTO si_trade_calendar VALUES (:d, 1)"), {"d": d})
        # 10 stocks in 计算机: 3 qualified candidates (up ~2.5% on td), 3 limit-up boards (10%), 4 steady (+1%)
        stocks = [
            ("600101", "主线A", "计算机", "cand"),
            ("600102", "主线B", "计算机", "cand"),
            ("600103", "主线C超行业上限", "计算机", "cand"),
            ("600104", "连板1", "计算机", "zt"),
            ("600105", "连板2", "计算机", "zt"),
            ("600106", "连板3", "计算机", "zt"),
            ("600107", "跟风1", "计算机", "comp"),
            ("600108", "跟风2", "计算机", "comp"),
            ("600109", "跟风3", "计算机", "comp"),
            ("600110", "跟风4", "计算机", "comp"),
        ] + [(f"6005{i:02d}", f"普通{i}", "机械设备", "bg") for i in range(10)]
        for sc, nm, ind, _ in stocks:
            conn.execute(text("INSERT INTO sm_stock_snapshot VALUES (:c,:n,:ind,10,10,10,0,3e8,3.0,20,1e10,0)"), {"c": sc, "n": nm, "ind": ind})
        for idx, d in enumerate(days[:25]):
            for r_i, (sc, nm, ind, role) in enumerate(stocks):
                if idx < 22:
                    pct = 0.2
                elif idx in (22, 23):
                    pct = 1.2 if ind == "计算机" else -0.2
                else:
                    pct = 2.5 if role == "cand" else (10.0 if role == "zt" else (1.2 if role == "comp" else -0.3))
                pre = 10.0 if idx == 0 else conn.execute(
                    text("SELECT close FROM sm_stock_kline WHERE stock_code=:c AND trade_date=:d"),
                    {"c": sc, "d": days[idx - 1]},
                ).scalar()
                cl = round(float(pre) * (1.0 + pct / 100.0), 4)
                conn.execute(
                    text("INSERT INTO sm_stock_kline VALUES (:c,:d,1,0,:op,:hi,:lo,:cl,:pre,:pct,1000000,320000000)"),
                    {"c": sc, "d": d, "op": pre, "hi": max(pre, cl), "lo": min(pre, cl), "cl": cl, "pre": pre, "pct": pct},
                )
                flow = (4.0e7 - r_i * 2.0e6) if role == "cand" else -1.0e7
                conn.execute(
                    text("INSERT INTO sm_stock_capital_flow_daily VALUES (:c,:d,:f,0,0,0,0)"),
                    {"c": sc, "d": d, "f": flow},
                )

    plan = build_post_close_plan(eng, td)
    assert plan["status"] == "READY"
    assert plan["market"]["mainline_on"] is True
    ml = plan["candidates"]["domestic_mainline"]
    assert len(ml) == 2  # MAX_PER_INDUSTRY=2 caps 600103
    assert all(x["requires_market_open_up_pct"] == 50.0 for x in ml)

    vp = build_operation_plan(ml[0], signal_date=td, buy_date=days[25], sell_date=days[25], rank=1)
    pool_doc = {
        "schema": POOL_SCHEMA,
        "status": "READY",
        "trade_date": td,
        "verified_strategy_version": VERIFIED_STRATEGY_VERSION,
        "flat_items": [{"stock_code": ml[0]["stock_code"], "stock_name": ml[0]["stock_name"], "lane": "mainline", "close": 10.0, "verified_plan": dict(vp)}],
    }
    # Weak open (42% red < 50%) -> domestic_mainline INVALIDATED
    weak_res = confirm_auction_pool(eng, pool_doc, quotes_by_code={ml[0]["stock_code"]: {"open": 10.12, "pre_close": 10.0}}, market_open_up_pct=42.0, persist=False)
    assert weak_res["flat_items"][0]["auction_status"] == "INVALIDATED"
    assert "红开" in weak_res["flat_items"][0]["auction_note"]

    # Strong open (58% red >= 50%) -> domestic_mainline EXECUTABLE
    strong_res = confirm_auction_pool(eng, pool_doc, quotes_by_code={ml[0]["stock_code"]: {"open": 10.12, "pre_close": 10.0}}, market_open_up_pct=58.0, persist=False)
    assert strong_res["flat_items"][0]["auction_status"] == "EXECUTABLE"


def test_dynamic_structural_exits_limit_up_lock_climax_tp_and_ma5_trail():
    eng = _mem_db()
    # 3 stocks bought at 10.0 on 2026-12-22 (50k / 3 slots = 1,100 shares each):
    # 600001: Day 2 climax blowoff (high=10.80 >= +7%, pullback -5.56%, red close 10.20 < open 10.50, 2.5x vol) -> CLIMAX_TAKE_PROFIT
    # 600002: Day 2 sealed limit-up (+10%) -> stays locked! Day 3 breaks MA5 -> MA5_TRAIL_EXIT
    # 600003: Day 2 hits +7.5% partial TP (10.85) -> sells 500sh & raises stop to BE 10.03; Day 3 hits +18% -> wide MA10 trail;
    #         Day 4 dips below MA5 while staying above MA10 -> holds; Day 5 breaks MA10 -> WIDE_TRAIL_TP with full campaign PnL!
    base_days = [
        "2026-12-09", "2026-12-10", "2026-12-11", "2026-12-14", "2026-12-15",
        "2026-12-16", "2026-12-17", "2026-12-18", "2026-12-21", "2026-12-22",
    ]
    with eng.begin() as conn:
        for sc in ("600001", "600002", "600003"):
            for d in base_days:
                conn.execute(
                    text("INSERT INTO sm_stock_kline VALUES (:c,:d,1,0,10.0,10.1,9.9,10.0,10.0,0.0,100000,1e8)"),
                    {"c": sc, "d": d},
                )
        # Day 2 (2026-12-23)
        conn.execute(text("INSERT INTO sm_stock_kline VALUES ('600001','2026-12-23',1,0,10.50,10.80,10.15,10.20,10.0,2.0,250000,2.5e8)"))
        conn.execute(text("INSERT INTO sm_stock_kline VALUES ('600002','2026-12-23',1,0,10.50,11.00,10.40,11.00,10.0,10.0,150000,1.6e8)"))
        conn.execute(text("INSERT INTO sm_stock_kline VALUES ('600003','2026-12-23',1,0,10.20,10.85,10.15,10.65,10.0,6.5,120000,1.2e8)"))
        # Day 3 (2026-12-24): 600002 breaks below MA5 (~10.21) to 10.05; 600003 surges to 11.80 (+18% -> wide MA10 trail!)
        conn.execute(text("INSERT INTO sm_stock_kline VALUES ('600002','2026-12-24',1,0,10.80,10.90,10.00,10.05,11.0,-8.6,180000,1.8e8)"))
        conn.execute(text("INSERT INTO sm_stock_kline VALUES ('600003','2026-12-24',1,0,10.75,11.80,10.70,11.60,10.65,8.9,140000,1.6e8)"))
        # Day 4 (2026-12-25): 600003 pulls back to 11.20 (above MA10 ~10.35 and above peak*0.91=10.74, even if near MA5) -> holds!
        conn.execute(text("INSERT INTO sm_stock_kline VALUES ('600003','2026-12-25',1,0,11.50,11.60,11.10,11.20,11.60,-3.4,110000,1.2e8)"))
        # Day 5 (2026-12-28): 600003 drops to 10.30 (< peak*0.91=10.74 and < MA10 ~10.38) -> WIDE_TRAIL_TP
        conn.execute(text("INSERT INTO sm_stock_kline VALUES ('600003','2026-12-28',1,0,11.00,11.10,10.25,10.30,11.20,-8.0,130000,1.3e8)"))

    caps = {"effective_position_cap_pct": 100, "effective_single_cap_pct": 50.0, "binding_source": "action_policy"}
    items = [
        {"stock_code": sc, "stock_name": f"票{i}", "industry": f"行{i}", "lane": "short_term", "wallet": "main", "strategy_key": "icepoint", "close": 10.0, "auction_open": 10.0, "auction_status": "EXECUTABLE", "verified_plan": {"wallet": "main", "strategy_key": "icepoint", "stop_price": 9.50}}
        for i, sc in enumerate(("600001", "600003"), start=1)
    ]
    seed_paper_minutes(eng, {
        ("600001", "2026-12-22"): (10, [10]), ("600003", "2026-12-22"): (10, [10]),
        ("600001", "2026-12-23"): (10, [10.50, 10.20]),
        ("600003", "2026-12-23"): (10, [10.85, 10.79, 10.65]),
        ("600001", "2026-12-24"): (10.20, [10.10, 10.20]),
        ("600003", "2026-12-24"): (10.65, [10.75, 11.60]),
        ("600003", "2026-12-25"): (11.60, [11.50, 11.20]),
        ("600003", "2026-12-28"): (11.20, [11, 10.30]),
        ("600003", "2026-12-29"): (10.30, [10.35]),
    })
    freeze_paper(
        eng,
        market_truth={"trade_date": "2026-12-21"},
        action_pool={"trade_date": "2026-12-21", "execution_date": "2026-12-22", "verified_strategy_version": VERIFIED_STRATEGY_VERSION, "decision": {"status": "TRADE"}, "flat_items": items},
        effective_caps=caps,
        mode="auction",
    )
    empty_pool = lambda d: {"trade_date": d, "verified_strategy_version": VERIFIED_STRATEGY_VERSION, "flat_items": []}
    s_d1 = sync_unified_paper_ledger(eng, market_truth={"trade_date": "2026-12-22"}, action_pool=empty_pool("2026-12-22"), effective_caps=caps, mode="review")
    assert s_d1["open_positions_count"] == 2
    assert s_d1["initial_capital"] == 50000.0

    # Day 2: 600001 exits CLIMAX_TAKE_PROFIT; 600003 takes 50% partial at +7.5% & raises stop to BE
    s_d2 = sync_unified_paper_ledger(eng, market_truth={"trade_date": "2026-12-23"}, action_pool=empty_pool("2026-12-23"), effective_caps=caps, mode="review")
    open_d2 = {p["stock_code"]: p for p in s_d2["open_positions"]}
    assert set(open_d2) == {"600001", "600003"}
    assert not s_d2["recent_closed_trades"]
    assert open_d2["600001"]["pending_exit"]["reason"] == "CLIMAX_TAKE_PROFIT"
    assert open_d2["600003"]["partial_exit_price"] == 10.79
    assert open_d2["600003"]["partial_taken"] is True
    assert open_d2["600003"]["shares"] < open_d2["600003"]["initial_shares"]
    assert open_d2["600003"]["hard_stop"] >= 10.03

    # Day 3: 600003 hits +18% -> wide MA10 trail active
    s_d3 = sync_unified_paper_ledger(eng, market_truth={"trade_date": "2026-12-24"}, action_pool=empty_pool("2026-12-24"), effective_caps=caps, mode="review")
    assert {p["stock_code"] for p in s_d3["open_positions"]} == {"600003"}
    assert s_d3["recent_closed_trades"][0]["exit_price"] == 10.10
    assert s_d3["recent_closed_trades"][0]["exit_reason"] == "CLIMAX_TAKE_PROFIT"
    assert s_d3["open_positions"][0]["peak_pnl_pct"] >= 15.0

    # Day 4: 600003 survives mild pullback under wide MA10 trail
    s_d4 = sync_unified_paper_ledger(eng, market_truth={"trade_date": "2026-12-25"}, action_pool=empty_pool("2026-12-25"), effective_caps=caps, mode="review")
    assert {p["stock_code"] for p in s_d4["open_positions"]} == {"600003"}

    # Day 5: 600003 breaks wide trail -> WIDE_TRAIL_TP with combined partial + runner positive PnL
    s_d5 = sync_unified_paper_ledger(eng, market_truth={"trade_date": "2026-12-28"}, action_pool=empty_pool("2026-12-28"), effective_caps=caps, mode="review")
    assert s_d5["open_positions"][0]["pending_exit"]["reason"] == "WIDE_TRAIL_TP"
    s_d6 = review(eng, "2026-12-29")
    assert s_d6["open_positions_count"] == 0
    tr = s_d6["recent_closed_trades"][0]
    assert tr["stock_code"] == "600003"
    assert tr["exit_reason"] == "WIDE_TRAIL_TP"
    assert tr["partial_taken"] is True
    assert tr["pnl_yuan"] > 800.0 and tr["net_ret_pct"] > 4.0

    # Verify sealed limit-up lock on Day 2 -> MA5_TRAIL_EXIT on Day 3 independently
    eng2 = _mem_db()
    with eng2.begin() as conn:
        for d in ["2026-12-16", "2026-12-17", "2026-12-18", "2026-12-21", "2026-12-22"]:
            conn.execute(text("INSERT INTO sm_stock_kline VALUES ('600002',:d,1,0,10.0,10.2,9.9,10.0,10.0,0.0,100000,1e8)"), {"d": d})
        conn.execute(text("INSERT INTO sm_stock_kline VALUES ('600002','2026-12-23',1,0,10.2,11.0,10.1,11.0,10.0,10.0,180000,2e8)"))
        conn.execute(text("INSERT INTO sm_stock_kline VALUES ('600002','2026-12-24',1,0,10.9,11.0,10.0,10.22,11.0,-7.1,150000,1.5e8)"))
    item2 = [{"stock_code": "600002", "stock_name": "封板票", "industry": "行2", "lane": "short_term", "wallet": "main", "strategy_key": "icepoint", "close": 10.0, "auction_open": 10.0, "auction_status": "EXECUTABLE", "verified_plan": {"wallet": "main", "strategy_key": "icepoint", "stop_price": 9.50}}]
    seed_paper_minutes(eng2, {
        ("600002", "2026-12-22"): (10, [10]), ("600002", "2026-12-23"): (10, [10.2, 11]),
        ("600002", "2026-12-24"): (11, [10.20, 10.22]), ("600002", "2026-12-25"): (10.22, [10]),
    })
    freeze_paper(eng2, market_truth={"trade_date": "2026-12-21"}, action_pool={"trade_date": "2026-12-21", "execution_date": "2026-12-22", "verified_strategy_version": VERIFIED_STRATEGY_VERSION, "decision": {"status": "TRADE"}, "flat_items": item2}, effective_caps=caps, mode="auction")
    sync_unified_paper_ledger(eng2, market_truth={"trade_date": "2026-12-22"}, action_pool=empty_pool("2026-12-22"), effective_caps=caps, mode="review")
    s2_d2 = sync_unified_paper_ledger(eng2, market_truth={"trade_date": "2026-12-23"}, action_pool=empty_pool("2026-12-23"), effective_caps=caps, mode="review")
    assert {p["stock_code"] for p in s2_d2["open_positions"]} == {"600002"}  # Sealed ZT locked!
    s2_d3 = sync_unified_paper_ledger(eng2, market_truth={"trade_date": "2026-12-24"}, action_pool=empty_pool("2026-12-24"), effective_caps=caps, mode="review")
    assert s2_d3["open_positions"][0]["pending_exit"]["reason"] == "MA5_TRAIL_EXIT"
    assert review(eng2, "2026-12-25")["recent_closed_trades"][0]["exit_reason"] == "MA5_TRAIL_EXIT"


def test_s4_50k_sizing_time_cut_indivisible_lot_and_drawdown_circuit_breaker():
    assert ACCOUNT_CAPITAL_YUAN == 50_000.0
    assert WALLETS["main"]["slots"] == 2
    assert WALLETS["main"]["cap_pct"] == 100.0
    assert WALLETS["main"]["stop_ratio"] == 0.95

    vp = build_operation_plan({"strategy_key": "icepoint", "close": 20.0}, signal_date="2026-12-22", buy_date="2026-12-23", sell_date="2026-12-24", rank=1)
    assert vp["account_capital_yuan"] == 50_000.0
    assert vp["weight_pct"] == 50.0
    assert vp["stop_price"] == 19.0
    assert vp["partial_tp_price"] == 21.5
    assert vp["breakeven_stop_price"] == 20.06
    assert vp["account_circuit_breaker_dd_pct"] == 12.0

    # Paper ledger: Day-3 TIME_CUT (<+2% no partial) + indivisible 100-share lot (¥160/sh -> 1 lot ¥16k <= ¥25k) BE_STOP
    eng = _mem_db()
    with eng.begin() as conn:
        conn.execute(text("CREATE TABLE st_equity_daily_v2 (account_id VARCHAR(64), trade_date VARCHAR(10), total_equity REAL, peak_equity REAL, drawdown REAL)"))
        for d in ["2026-12-17", "2026-12-18", "2026-12-21", "2026-12-22"]:
            conn.execute(text("INSERT INTO sm_stock_kline VALUES ('600011',:d,1,0,10.0,10.1,9.9,10.0,10.0,0.0,100000,1e8)"), {"d": d})
            conn.execute(text("INSERT INTO sm_stock_kline VALUES ('600012',:d,1,0,160.0,162.0,158.0,160.0,160.0,0.0,100000,2e8)"), {"d": d})
        # Day 2 (12-23): 600011 sluggish (+1.0% -> stays through Day 2); 600012 (100sh @ 160) surges to 174.0 (+8.75% -> indivisible lot raises stop to 161.60)
        conn.execute(text("INSERT INTO sm_stock_kline VALUES ('600011','2026-12-23',1,0,10.05,10.20,9.95,10.10,10.0,1.0,100000,1e8)"))
        conn.execute(text("INSERT INTO sm_stock_kline VALUES ('600012','2026-12-23',1,0,161.0,174.0,160.4,170.0,160.0,6.25,110000,2e8)"))
        # Day 3 (12-24): 600011 still <+2% (10.12) -> TIME_CUT; 600012 dips to 161.0 (<= raised BE stop 161.60) -> BE_STOP
        conn.execute(text("INSERT INTO sm_stock_kline VALUES ('600011','2026-12-24',1,0,10.10,10.18,10.02,10.12,10.10,0.2,100000,1e8)"))
        conn.execute(text("INSERT INTO sm_stock_kline VALUES ('600012','2026-12-24',1,0,168.0,169.0,161.0,162.4,170.0,-4.5,120000,2e8)"))

    caps = {"effective_position_cap_pct": 100, "effective_single_cap_pct": 50.0, "binding_source": "action_policy"}
    items = [
        {"stock_code": "600011", "stock_name": "滞涨股", "industry": "电子", "lane": "short_term", "wallet": "main", "strategy_key": "icepoint", "close": 10.0, "auction_open": 10.0, "auction_status": "EXECUTABLE", "verified_plan": {"wallet": "main", "strategy_key": "icepoint", "stop_price": 9.50}},
        {"stock_code": "600012", "stock_name": "高价一手股", "industry": "计算机", "lane": "short_term", "wallet": "main", "strategy_key": "icepoint", "close": 160.0, "auction_open": 160.0, "auction_status": "EXECUTABLE", "verified_plan": {"wallet": "main", "strategy_key": "icepoint", "stop_price": 152.0}},
    ]
    seed_paper_minutes(eng, {
        ("600011", "2026-12-22"): (10, [10]), ("600012", "2026-12-22"): (160, [160]),
        ("600011", "2026-12-23"): (10, [10.10]), ("600012", "2026-12-23"): (160, [174, 170]),
        ("600011", "2026-12-24"): (10.10, [10.12]), ("600012", "2026-12-24"): (170, [161, 162.4]),
        ("600011", "2026-12-25"): (10.12, [10.10]),
    })
    freeze_paper(
        eng,
        market_truth={"trade_date": "2026-12-21"},
        action_pool={"trade_date": "2026-12-21", "execution_date": "2026-12-22", "verified_strategy_version": VERIFIED_STRATEGY_VERSION, "decision": {"status": "TRADE"}, "flat_items": items},
        effective_caps=caps,
        mode="auction",
    )
    empty_pool = lambda d: {"trade_date": d, "verified_strategy_version": VERIFIED_STRATEGY_VERSION, "flat_items": []}
    sync_unified_paper_ledger(eng, market_truth={"trade_date": "2026-12-22"}, action_pool=empty_pool("2026-12-22"), effective_caps=caps, mode="review")
    s_d2 = sync_unified_paper_ledger(eng, market_truth={"trade_date": "2026-12-23"}, action_pool=empty_pool("2026-12-23"), effective_caps=caps, mode="review")
    by_p2 = {p["stock_code"]: p for p in s_d2["open_positions"]}
    assert set(by_p2) == {"600011", "600012"}
    assert by_p2["600012"]["shares"] == 100 and by_p2["600012"]["partial_taken"] is True
    assert by_p2["600012"]["hard_stop"] == 161.6

    s_d3 = sync_unified_paper_ledger(eng, market_truth={"trade_date": "2026-12-24"}, action_pool=empty_pool("2026-12-24"), effective_caps=caps, mode="review")
    assert s_d3["open_positions"][0]["pending_exit"]["reason"] == "TIME_CUT"
    s_d4 = review(eng, "2026-12-25")
    assert s_d4["open_positions_count"] == 0
    exits = {t["stock_code"]: t["exit_reason"] for t in s_d4["recent_closed_trades"]}
    assert exits == {"600011": "TIME_CUT", "600012": "BE_STOP"}

    # Drawdown governor: >= 12% triggers hard circuit breaker (0% cap)
    with eng.begin() as conn:
        conn.execute(text("INSERT INTO st_equity_daily_v2 VALUES ('paper-main-v2', '2026-12-29', 43500.0, 50000.0, 0.13)"))
    with eng.connect() as conn:
        gov = evaluate_account_drawdown_governor(conn, "paper-main-v2")
    assert gov["state"] == "CIRCUIT_BREAKER_12"
    assert gov["cap_override_pct"] == 0
    assert gov["position_scale"] == 0.0


def test_plan_b_max2_tamed_leader_priority_au_quick_and_euphoric_ceiling():
    """Verify Plan B (50k pure-stock max-2): >=85% euphoric mainline block, S4 priority, tamed_leader cap & au_quick exits."""
    from server.engine.verified_strategy import (
        MAINLINE_MARKET_OPEN_UP_MAX_PCT,
        MAINLINE_MARKET_OPEN_UP_MIN_PCT,
        TAMED_LEADER_WEAK_WEIGHT_PCT,
        auction_gate,
    )

    # 1. Mainline 09:26 red-open window [50%, 85%): cold (<50%) and euphoric (>=85%) both rejected!
    st_cold, _ = auction_gate(1.0, at_limit=False, requires_market_open_up_pct=MAINLINE_MARKET_OPEN_UP_MIN_PCT, max_market_open_up_pct=MAINLINE_MARKET_OPEN_UP_MAX_PCT, market_open_up_pct=42.0)
    st_ok, _ = auction_gate(1.0, at_limit=False, requires_market_open_up_pct=MAINLINE_MARKET_OPEN_UP_MIN_PCT, max_market_open_up_pct=MAINLINE_MARKET_OPEN_UP_MAX_PCT, market_open_up_pct=68.0)
    st_euph, note_euph = auction_gate(1.0, at_limit=False, requires_market_open_up_pct=MAINLINE_MARKET_OPEN_UP_MIN_PCT, max_market_open_up_pct=MAINLINE_MARKET_OPEN_UP_MAX_PCT, market_open_up_pct=88.5)
    assert st_cold == "INVALIDATED"
    assert st_ok == "EXECUTABLE"
    assert st_euph == "INVALIDATED" and "85%" in note_euph

    # 2. Tamed Leader operation plan: 30% strong / 12% weak, -8% (10cm) / -11% (20cm), no broad open gate
    vp_tl10 = build_operation_plan({"stock_code": "600888", "strategy_key": "tamed_leader", "close": 10.0, "slot_weight_pct": 30.0}, signal_date="2026-12-22", buy_date="2026-12-23", sell_date="2026-12-24", rank=2)
    vp_tl20 = build_operation_plan({"stock_code": "300888", "strategy_key": "tamed_leader", "close": 10.0, "slot_weight_pct": TAMED_LEADER_WEAK_WEIGHT_PCT, "is_20cm": True}, signal_date="2026-12-22", buy_date="2026-12-23", sell_date="2026-12-24", rank=2)
    assert vp_tl10["exit_profile"] == "au_quick" and vp_tl10["weight_pct"] == 30.0 and vp_tl10["stop_price"] == 9.20 and vp_tl10["requires_market_open_up_pct"] is None
    assert vp_tl20["exit_profile"] == "au_quick" and vp_tl20["weight_pct"] == 12.0 and vp_tl20["stop_price"] == 8.90 and vp_tl20["gap_up_skip_pct"] == 12.0
    st_tl_pass, _ = auction_gate(6.0, at_limit=False, gap_up_skip_pct=vp_tl10["gap_up_skip_pct"], gap_down_skip_pct=vp_tl10["gap_down_skip_pct"])
    st_tl_hi, _ = auction_gate(8.0, at_limit=False, gap_up_skip_pct=vp_tl10["gap_up_skip_pct"], gap_down_skip_pct=vp_tl10["gap_down_skip_pct"])
    assert st_tl_pass == "EXECUTABLE" and st_tl_hi == "INVALIDATED"

    # 3. Paper ledger: 1 S4 (50%) + 2 tamed_leaders -> opens S4 FIRST + AT MOST 1 tamed_leader (12% weak), total = 2!
    eng = _mem_db()
    with eng.begin() as conn:
        for d in ["2026-12-17", "2026-12-18", "2026-12-21", "2026-12-22"]:
            conn.execute(text("INSERT INTO sm_stock_kline VALUES ('600201',:d,1,0,10.0,10.1,9.9,10.0,10.0,0.0,100000,1e8)"), {"d": d})
            conn.execute(text("INSERT INTO sm_stock_kline VALUES ('300202',:d,1,0,10.0,10.1,9.9,10.0,10.0,0.0,100000,4e8)"), {"d": d})
        # Day 2 (12-23): 300202 (tamed_leader) spikes to 10.60 (+6% >= +4.5%) -> QUICK_TP!
        conn.execute(text("INSERT INTO sm_stock_kline VALUES ('600201','2026-12-23',1,0,10.1,10.3,10.0,10.2,10.0,2.0,100000,1e8)"))
        conn.execute(text("INSERT INTO sm_stock_kline VALUES ('300202','2026-12-23',1,0,10.1,10.60,9.9,10.2,10.0,2.0,150000,5e8)"))

    caps = {"effective_position_cap_pct": 100, "effective_single_cap_pct": 50.0, "binding_source": "action_policy"}
    pool_mix = {
        "trade_date": "2026-12-21",
        "execution_date": "2026-12-22",
        "verified_strategy_version": VERIFIED_STRATEGY_VERSION,
        "decision": {"status": "TRADE"},
        "flat_items": [
            # Intentionally place tamed_leaders BEFORE S4 to prove S4 priority sorting + max-1 tamed_leader cap!
            {"stock_code": "300202", "stock_name": "强龙1", "industry": "计算机", "lane": "short_term", "wallet": "main", "strategy_key": "tamed_leader", "close": 10.0, "auction_open": 10.0, "auction_status": "EXECUTABLE", "verified_plan": {"wallet": "main", "strategy_key": "tamed_leader", "exit_profile": "au_quick", "max_slot_weight_pct": 12.0, "stop_ratio": 0.89}},
            {"stock_code": "300203", "stock_name": "强龙2禁超1槽", "industry": "传媒", "lane": "short_term", "wallet": "main", "strategy_key": "tamed_leader", "close": 10.0, "auction_open": 10.0, "auction_status": "EXECUTABLE", "verified_plan": {"wallet": "main", "strategy_key": "tamed_leader", "exit_profile": "au_quick", "max_slot_weight_pct": 12.0, "stop_ratio": 0.89}},
            {"stock_code": "600201", "stock_name": "S4主力优先", "industry": "电子", "lane": "mainline", "wallet": "main", "strategy_key": "domestic_mainline", "close": 10.0, "auction_open": 10.0, "auction_status": "EXECUTABLE", "verified_plan": {"wallet": "main", "strategy_key": "domestic_mainline", "exit_profile": "asymmetric_split", "max_slot_weight_pct": 50.0, "stop_ratio": 0.95}},
        ],
    }
    seed_paper_minutes(eng, {
        ("600201", "2026-12-22"): (10, [10]), ("300202", "2026-12-22"): (10, [10]),
        ("600201", "2026-12-23"): (10, [10.2]), ("300202", "2026-12-23"): (10, [10.60, 10.40, 10.20]),
    })
    s_auc = freeze_paper(eng, market_truth={"trade_date": "2026-12-21"}, action_pool=pool_mix, effective_caps=caps, mode="auction")
    assert not s_auc["open_positions"]
    filled = review(eng, "2026-12-22")
    by_open = {p["stock_code"]: p for p in filled["open_positions"]}
    assert set(by_open) == {"600201", "300202"}  # S4 took slot 1 (50%), 300202 took slot 2 (12%), 300203 skipped!
    assert by_open["600201"]["shares"] == 2400  # Fees are included within the 25k cap.
    assert by_open["300202"]["shares"] == 500   # Fees are included within the 6k cap.
    assert by_open["300202"]["hard_stop"] == 8.9
    assert s_auc["tri_wallet_summary"]["stock_weight_pct"] == 100 and s_auc["tri_wallet_summary"]["etf_weight_pct"] == 0

    empty_pool = lambda d: {"trade_date": d, "verified_strategy_version": VERIFIED_STRATEGY_VERSION, "flat_items": []}
    sync_unified_paper_ledger(eng, market_truth={"trade_date": "2026-12-22"}, action_pool=empty_pool("2026-12-22"), effective_caps=caps, mode="review")
    s_d2 = sync_unified_paper_ledger(eng, market_truth={"trade_date": "2026-12-23"}, action_pool=empty_pool("2026-12-23"), effective_caps=caps, mode="review")
    assert {p["stock_code"] for p in s_d2["open_positions"]} == {"600201"}
    assert s_d2["recent_closed_trades"][0]["stock_code"] == "300202"
    assert s_d2["recent_closed_trades"][0]["exit_reason"] == "QUICK_TP"
    assert s_d2["recent_closed_trades"][0]["exit_price"] == 10.40

    # 4. Tamed Leader Day-3 QUICK_TIME_EXIT when neither stopped nor +4.5% TP nor sealed ZT
    eng3 = _mem_db()
    with eng3.begin() as conn:
        for d in ["2026-12-18", "2026-12-21", "2026-12-22"]:
            conn.execute(text("INSERT INTO sm_stock_kline VALUES ('600301',:d,1,0,10.0,10.1,9.9,10.0,10.0,0.0,100000,4e8)"), {"d": d})
        conn.execute(text("INSERT INTO sm_stock_kline VALUES ('600301','2026-12-23',1,0,10.0,10.30,9.80,10.10,10.0,1.0,100000,4e8)"))
        conn.execute(text("INSERT INTO sm_stock_kline VALUES ('600301','2026-12-24',1,0,10.1,10.25,9.90,10.05,10.1,-0.5,100000,4e8)"))
    pool_t3 = {
        "trade_date": "2026-12-21", "execution_date": "2026-12-22",
        "verified_strategy_version": VERIFIED_STRATEGY_VERSION, "decision": {"status": "TRADE"},
        "flat_items": [{"stock_code": "600301", "stock_name": "强龙平走", "industry": "电子", "lane": "short_term", "wallet": "main", "strategy_key": "tamed_leader", "close": 10.0, "auction_open": 10.0, "auction_status": "EXECUTABLE", "verified_plan": {"wallet": "main", "strategy_key": "tamed_leader", "exit_profile": "au_quick", "max_slot_weight_pct": 30.0, "stop_ratio": 0.92}}],
    }
    seed_paper_minutes(eng3, {
        ("600301", "2026-12-22"): (10, [10]), ("600301", "2026-12-23"): (10, [10.10]),
        ("600301", "2026-12-24"): (10.10, [10.05]), ("600301", "2026-12-25"): (10.05, [9.98]),
    })
    freeze_paper(eng3, market_truth={"trade_date": "2026-12-21"}, action_pool=pool_t3, effective_caps=caps, mode="auction")
    sync_unified_paper_ledger(eng3, market_truth={"trade_date": "2026-12-22"}, action_pool=empty_pool("2026-12-22"), effective_caps=caps, mode="review")
    s3_d2 = sync_unified_paper_ledger(eng3, market_truth={"trade_date": "2026-12-23"}, action_pool=empty_pool("2026-12-23"), effective_caps=caps, mode="review")
    assert s3_d2["open_positions_count"] == 1  # Day 2 stays open!
    s3_d3 = sync_unified_paper_ledger(eng3, market_truth={"trade_date": "2026-12-24"}, action_pool=empty_pool("2026-12-24"), effective_caps=caps, mode="review")
    assert s3_d3["open_positions"][0]["pending_exit"]["reason"] == "QUICK_TIME_EXIT"
    assert review(eng3, "2026-12-25")["recent_closed_trades"][0]["exit_price"] == 9.98


def test_with_live_quotes_recomputes_s4_holding_stop_and_partial_tp(monkeypatch):
    from server.engine.solo_cockpit import _with_live_quotes

    eng = _mem_db()
    with eng.begin() as conn:
        conn.execute(text("CREATE TABLE sm_stock_current (stock_code VARCHAR(16), price REAL, change_pct REAL, snapshot_at VARCHAR(32))"))
        conn.execute(text("INSERT INTO sm_stock_current VALUES ('600571', 11.82, -4.5, '2026-12-30 14:50:00')"))
        conn.execute(text("INSERT INTO sm_stock_current VALUES ('600843', 7.75, 4.2, '2026-12-30 14:50:00')"))

    monkeypatch.setattr("server.engine.market_truth.enrich_candidates_live_news_and_badges", lambda *a, **k: None)
    monkeypatch.setattr("server.engine.market_truth.attach_capital_flow_breakdown", lambda *a, **k: None)
    monkeypatch.setattr("server.engine.intraday_pulse.build_live_intraday_pulse", lambda *a, **k: {"active": False})
    monkeypatch.setattr("server.engine.ai_copilot.get_ai_trading_copilot", lambda *a, **k: {"status": "READY", "text": ""})
    monkeypatch.setattr("server.engine.arena_evolution.build_arena_leaderboard", lambda *a, **k: {"rows": []})
    monkeypatch.setattr("server.engine.arena_evolution.load_daily_self_review", lambda *a, **k: {})

    def _fake_overlay(_eng, items, **_kw):
        live = {"600571": (11.82, -4.5), "600843": (7.75, 4.2)}
        for it in items:
            c = it.get("stock_code")
            if c in live:
                it["live_price"], it["live_change_pct"] = live[c]
        return {"quote_is_live": True, "live_snapshot_at": "2026-12-30 14:50:00"}

    monkeypatch.setattr("server.engine.market_truth.overlay_live_quotes_on_items", _fake_overlay)

    payload = {
        "status": "ok",
        "trade_date": "2026-12-29",
        "close_trade_date": "2026-12-29",
        "applicable_trade_date": "2026-12-30",
        "playbooks": {"dragons": [], "pullbacks": []},
        "holdings_guard": {
            "count": 2,
            "alert_count": 0,
            "items": [
                {"stock_code": "600571", "stock_name": "信雅达", "cost_price": 12.60, "close": 12.38, "pnl_pct": -1.75, "severity": "safe", "verdict": "HOLD", "label": "🟢 拿得住（缩量健康）", "action": "继续持有"},
                {"stock_code": "600843", "stock_name": "上工申贝", "cost_price": 7.16, "close": 7.40, "pnl_pct": 3.35, "severity": "safe", "verdict": "HOLD", "label": "🟢 拿得住", "action": "继续持有"},
            ],
        },
    }
    res = _with_live_quotes(eng, payload)
    hg = res["holdings_guard"]
    by_c = {x["stock_code"]: x for x in hg["items"]}
    assert hg["alert_count"] == 1
    assert by_c["600571"]["verdict"] == "EXIT_STOP" and by_c["600571"]["severity"] == "danger"
    assert "-6.19%" in by_c["600571"]["label"]
    assert "+7.5%" in by_c["600843"]["label"] and "先卖一半" in by_c["600843"]["label"]


def test_ai_trading_copilot_live_cache_and_graceful_fallback(monkeypatch):
    monkeypatch.setenv("PROBIGA_DISABLE_LOCAL_AGY", "1")
    eng = _mem_db()
    ai_copilot._MEM_CACHE.clear()
    cockpit = {
        "close_trade_date": "2026-12-29",
        "market": {"breadth_pct": 62.0, "total_amount_yi": 15200, "limit_up": 65, "limit_down": 8},
        "decision": {"headline": "🟢 国内主线候选就绪"},
        "mainline_radar": {"sectors": [{"industry": "计算机"}], "hot_clusters": [], "domestic_news_highlights": []},
        "playbooks": {"dragons": [{"stock_code": "601360", "stock_name": "三六零", "industry": "计算机", "close": 11.2, "change_pct": 2.4}], "pullbacks": []},
        "holdings_guard": {"items": [{"stock_code": "600843", "stock_name": "上工申贝", "close": 7.52, "cost_price": 7.11, "pnl_pct": 5.8, "ma5": 7.20}]},
    }

    # 1. Mocked live Gemini refresh writes KV cache & memory cache
    monkeypatch.setattr("server.common.gemini_api.is_gemini_configured", lambda: True)
    calls = {"n": 0}

    def _fake_gen(prompt, **kwargs):
        calls["n"] += 1
        assert "三六零" in prompt and "上工申贝" in prompt
        return {
            "model": "gemini-4-hydrogen",
            "text": "【当下定性】市场放量修复，资金聚焦计算机。\n【机会与节奏】关注三六零回踩承接，不追高。\n【持仓处理】上工申贝浮盈沿5日线锁仓。\n【风控红线】单票硬止损-6.5%绝不手软。",
        }

    monkeypatch.setattr("server.common.gemini_api.generate_text", _fake_gen)
    r1 = ai_copilot.get_ai_trading_copilot(eng, cockpit, force_refresh=True)
    assert r1["source"] == "gemini"
    assert r1["model"] == "gemini-4-hydrogen"
    assert "三六零" in r1["text"]
    assert calls["n"] == 1

    # 2. Cached call hits memory/DB without re-invoking Gemini
    ai_copilot._MEM_CACHE.clear()
    r2 = ai_copilot.get_ai_trading_copilot(eng, cockpit, force_refresh=False, allow_async_llm=False)
    assert r2["source"] == "gemini"
    assert calls["n"] == 1

    # 3. Gemini failure falls back to DeepSeek when configured; if both fail -> grounded deterministic brief
    monkeypatch.setattr("server.common.gemini_api.generate_text", lambda *a, **kw: (_ for _ in ()).throw(TimeoutError("network")))
    monkeypatch.setenv("DEEPSEEK_API_KEY", "sk-test-ds")
    monkeypatch.setattr(ai_copilot, "_call_deepseek_chat", lambda prompt, **kw: ("【当下定性】DeepSeek补位解读。", "deepseek-chat"))
    r3_ds = ai_copilot.get_ai_trading_copilot(eng, cockpit, force_refresh=True)
    assert r3_ds["source"] == "deepseek"
    assert r3_ds["model"] == "deepseek-chat"
    assert "DeepSeek" in r3_ds["text"]

    monkeypatch.setattr(ai_copilot, "_call_deepseek_chat", lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("HTTP402")))
    r3 = ai_copilot.get_ai_trading_copilot(eng, cockpit, force_refresh=True)
    assert r3["source"] == "deterministic_fallback"
    assert "【当下定性】" in r3["text"] and "三六零" in r3["text"] and "上工申贝" in r3["text"]


def test_load_action_pool_ignores_stale_premarket_from_old_strategy_version():
    from server.engine.market_truth import _kv_write
    from server.engine.strategy_four_lanes import ACTION_POOL_KEY, load_action_pool

    eng = _mem_db()
    _kv_write(
        eng,
        ACTION_POOL_KEY,
        {
            "schema": POOL_SCHEMA,
            "by_date": {
                "2026-12-28": {
                    "status": "READY",
                    "trade_date": "2026-12-28",
                    "verified_strategy_version": VERIFIED_STRATEGY_VERSION,
                    "editions": {
                        "post_close": {
                            "status": "READY",
                            "edition": "post_close",
                            "trade_date": "2026-12-28",
                            "truth_hash": "same_hash",
                            "verified_strategy_version": VERIFIED_STRATEGY_VERSION,
                            "flat_items": [{"stock_code": "601360"}],
                        },
                        "premarket": {
                            "status": "READY",
                            "edition": "premarket",
                            "trade_date": "2026-12-28",
                            "truth_hash": "same_hash",
                            "verified_strategy_version": "dual-wallet-v1-20261227",
                            "flat_items": [],
                        },
                    },
                }
            },
        },
        updated_by="test",
    )
    loaded = load_action_pool(eng, trade_date="2026-12-28", edition="auto")
    assert loaded["verified_strategy_version"] == VERIFIED_STRATEGY_VERSION
    assert loaded["flat_items"] == [{"stock_code": "601360"}]


def test_drive_nature_active_follower_passive_and_daily_fallback():
    """Verify 6-class Active/Follower/Passive classification using 1m tape and daily fallback."""
    from server.engine.verified_strategy import classify_drive_nature

    eng = _mem_db()
    with eng.begin() as conn:
        conn.execute(text("CREATE TABLE sm_stock_minute (stock_code VARCHAR(16), trade_date VARCHAR(10), trade_time VARCHAR(20), price REAL)"))
        # Weak market day: market median = -1.8%, sector median = -2.0%
        # 1) 000938 Active Leader: 09:45 +2.9%, 11:30 +2.8%, close +4.5%
        for tt, px in (("2026-12-30 09:35:00", 10.25), ("2026-12-30 09:45:00", 10.29), ("2026-12-30 11:30:00", 10.28), ("2026-12-30 15:00:00", 10.45)):
            conn.execute(text("INSERT INTO sm_stock_minute VALUES ('000938', '2026-12-30', :tt, :px)"), {"tt": tt, "px": px})
        # 2) 000948 Follower Up: 09:45 -0.1%, 11:30 -0.7%, spikes late to +1.7%
        for tt, px in (("2026-12-30 09:35:00", 9.97), ("2026-12-30 09:45:00", 9.99), ("2026-12-30 11:30:00", 9.93), ("2026-12-30 15:00:00", 10.17)):
            conn.execute(text("INSERT INTO sm_stock_minute VALUES ('000948', '2026-12-30', :tt, :px)"), {"tt": tt, "px": px})
        # 3) 002812 Early Leader ZT: 09:32 +5%, 10:05 ZT
        for tt, px in (("2026-12-30 09:35:00", 10.65), ("2026-12-30 09:45:00", 10.70), ("2026-12-30 10:05:00", 11.00), ("2026-12-30 11:30:00", 11.00)):
            conn.execute(text("INSERT INTO sm_stock_minute VALUES ('002812', '2026-12-30', :tt, :px)"), {"tt": tt, "px": px})

    kmap = {
        "000938": {"open": 10.1, "high": 10.6, "low": 10.05, "close": 10.45, "pre_close": 10.0, "change_pct": 4.5, "main_net_inflow": 4.3e8, "industry": "计算机"},
        "000948": {"open": 10.0, "high": 10.36, "low": 9.90, "close": 10.17, "pre_close": 10.0, "change_pct": 1.7, "main_net_inflow": 0.5e8, "industry": "计算机"},
        "002812": {"open": 10.0, "high": 11.0, "low": 10.0, "close": 11.0, "pre_close": 10.0, "change_pct": 10.0, "main_net_inflow": 6.2e8, "industry": "电力设备"},
        "300115": {"open": 9.82, "high": 9.96, "low": 9.58, "close": 9.59, "pre_close": 10.0, "change_pct": -4.1, "main_net_inflow": -0.7e8, "industry": "电子"},
        "600999": {"open": 9.95, "high": 10.05, "low": 9.85, "close": 9.92, "pre_close": 10.0, "change_pct": -0.8, "main_net_inflow": 0.1e8, "industry": "电子"},
    }
    res = classify_drive_nature(
        eng,
        "2026-12-30",
        list(kmap.keys()),
        kline_map=kmap,
        market_median_pct=-1.8,
        industry_medians={"计算机": -2.1, "电力设备": -1.5, "电子": -2.5},
    )
    assert res["000938"]["code"] == "ACTIVE_LEAD" and res["000938"]["tier"] == 2 and res["000938"]["has_minute"] is True
    assert res["000948"]["code"] == "FOLLOWER_UP" and res["000948"]["tier"] == 0 and res["000948"]["has_minute"] is True
    assert res["002812"]["code"] == "ACTIVE_LEAD" and res["002812"]["first_zt_time"] == "10:05"
    assert res["300115"]["code"] == "ACTIVE_DOWN" and res["300115"]["tier"] == -1
    assert res["600999"]["code"] == "PASSIVE_DOWN" and res["600999"]["tier"] == 1
    assert res["000938"]["tier"] > res["000948"]["tier"]

    # Broad rally passive-up detection (market +2.0%, stock +0.6% with outflow)
    res_bull = classify_drive_nature(
        None,
        "2026-12-31",
        ["600500"],
        kline_map={"600500": {"open": 10.0, "high": 10.1, "low": 9.95, "close": 10.06, "pre_close": 10.0, "change_pct": 0.6, "main_net_inflow": -0.5e8, "industry": "银行"}},
        market_median_pct=2.0,
        industry_medians={"银行": 1.8},
    )
    assert res_bull["600500"]["code"] == "PASSIVE_UP" and res_bull["600500"]["has_minute"] is False
