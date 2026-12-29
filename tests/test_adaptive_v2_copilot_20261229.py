# -*- coding: utf-8 -*-
"""Focused regression tests for adaptive-v2-20261229 engine, dynamic structural exits & live AI copilot."""
from __future__ import annotations

from datetime import date, timedelta

from sqlalchemy import create_engine, text

from server.engine import ai_copilot
from server.engine.solo_risk_guard import sync_unified_paper_ledger
from server.engine.strategy_four_lanes import POOL_SCHEMA, confirm_auction_pool
from server.engine.verified_strategy import (
    VERIFIED_STRATEGY_VERSION,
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
    # 3 stocks bought at 10.0 on 2026-12-22:
    # 600001: Day 2 climax (+8% high, pullback -5.5% to 10.20, 2.2x vol) -> CLIMAX_TAKE_PROFIT
    # 600002: Day 2 sealed limit-up (+10%) -> holds! Day 3 breaks MA5 -> MA5_TRAIL_EXIT
    # 600003: Holds strong above MA5 all the way to Day 6 -> TREND_CYCLE_EXIT
    base_days = ["2026-12-16", "2026-12-17", "2026-12-18", "2026-12-21", "2026-12-22"]
    with eng.begin() as conn:
        for sc in ("600001", "600002", "600003"):
            for d in base_days:
                conn.execute(
                    text("INSERT INTO sm_stock_kline VALUES (:c,:d,1,0,10.0,10.1,9.9,10.0,10.0,0.0,100000,1e8)"),
                    {"c": sc, "d": d},
                )
        # Day 2 (2026-12-23)
        conn.execute(text("INSERT INTO sm_stock_kline VALUES ('600001','2026-12-23',1,0,10.2,10.80,10.15,10.20,10.0,2.0,250000,2.5e8)"))
        conn.execute(text("INSERT INTO sm_stock_kline VALUES ('600002','2026-12-23',1,0,10.5,11.00,10.40,11.00,10.0,10.0,150000,1.6e8)"))
        conn.execute(text("INSERT INTO sm_stock_kline VALUES ('600003','2026-12-23',1,0,10.2,10.60,10.15,10.50,10.0,5.0,120000,1.2e8)"))
        # Day 3 (2026-12-24): 600002 breaks below MA5 (~10.25) to 10.05; 600003 keeps rising (10.80)
        conn.execute(text("INSERT INTO sm_stock_kline VALUES ('600002','2026-12-24',1,0,10.8,10.90,10.00,10.05,11.0,-8.6,180000,1.8e8)"))
        conn.execute(text("INSERT INTO sm_stock_kline VALUES ('600003','2026-12-24',1,0,10.5,10.90,10.45,10.80,10.5,2.9,110000,1.2e8)"))
        # Day 4..6 for 600003 (keeps rising above MA5 until Day 6 cycle cap)
        for d, cl in [("2026-12-25", 11.00), ("2026-12-28", 11.20), ("2026-12-29", 11.40)]:
            conn.execute(
                text("INSERT INTO sm_stock_kline VALUES ('600003',:d,1,0,:cl,:cl,:cl,:cl,:cl,1.8,100000,1.1e8)"),
                {"d": d, "cl": cl},
            )

    caps = {"effective_position_cap_pct": 70, "effective_single_cap_pct": 17.5, "binding_source": "action_policy"}
    items = [
        {"stock_code": sc, "stock_name": f"票{i}", "industry": f"行{i}", "lane": "short_term", "wallet": "main", "strategy_key": "icepoint", "close": 10.0, "auction_open": 10.0, "auction_status": "EXECUTABLE", "verified_plan": {"wallet": "main", "strategy_key": "icepoint", "stop_price": 9.35}}
        for i, sc in enumerate(("600001", "600002", "600003"), start=1)
    ]
    sync_unified_paper_ledger(
        eng,
        market_truth={"trade_date": "2026-12-21"},
        action_pool={"trade_date": "2026-12-21", "execution_date": "2026-12-22", "verified_strategy_version": VERIFIED_STRATEGY_VERSION, "decision": {"status": "TRADE"}, "flat_items": items},
        effective_caps=caps,
        mode="auction",
    )
    empty_pool = lambda d: {"trade_date": d, "verified_strategy_version": VERIFIED_STRATEGY_VERSION, "flat_items": []}
    s_d1 = sync_unified_paper_ledger(eng, market_truth={"trade_date": "2026-12-22"}, action_pool=empty_pool("2026-12-22"), effective_caps=caps, mode="review")
    assert s_d1["open_positions_count"] == 3

    # Day 2: 600001 exits CLIMAX_TAKE_PROFIT; 600002 sealed limit-up stays; 600003 strong (+5%) stays
    s_d2 = sync_unified_paper_ledger(eng, market_truth={"trade_date": "2026-12-23"}, action_pool=empty_pool("2026-12-23"), effective_caps=caps, mode="review")
    assert {p["stock_code"] for p in s_d2["open_positions"]} == {"600002", "600003"}
    assert s_d2["recent_closed_trades"][0]["stock_code"] == "600001"
    assert s_d2["recent_closed_trades"][0]["exit_reason"] == "CLIMAX_TAKE_PROFIT"

    # Day 3: 600002 breaks MA5 -> MA5_TRAIL_EXIT; 600003 stays
    s_d3 = sync_unified_paper_ledger(eng, market_truth={"trade_date": "2026-12-24"}, action_pool=empty_pool("2026-12-24"), effective_caps=caps, mode="review")
    assert {p["stock_code"] for p in s_d3["open_positions"]} == {"600003"}
    assert s_d3["recent_closed_trades"][0]["exit_reason"] == "MA5_TRAIL_EXIT"

    # Day 4..6: 600003 rides trend and exits on Day 6 TREND_CYCLE_EXIT
    sync_unified_paper_ledger(eng, market_truth={"trade_date": "2026-12-25"}, action_pool=empty_pool("2026-12-25"), effective_caps=caps, mode="review")
    sync_unified_paper_ledger(eng, market_truth={"trade_date": "2026-12-28"}, action_pool=empty_pool("2026-12-28"), effective_caps=caps, mode="review")
    s_d6 = sync_unified_paper_ledger(eng, market_truth={"trade_date": "2026-12-29"}, action_pool=empty_pool("2026-12-29"), effective_caps=caps, mode="review")
    assert s_d6["open_positions_count"] == 0
    assert s_d6["recent_closed_trades"][0]["stock_code"] == "600003"
    assert s_d6["recent_closed_trades"][0]["exit_reason"] == "TREND_CYCLE_EXIT"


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
