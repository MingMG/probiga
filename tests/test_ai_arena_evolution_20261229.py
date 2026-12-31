# -*- coding: utf-8 -*-
"""Regression tests for local agy LLM integration, Challenger Paper Arena, AI Daily Self-Review & Windows co-located lease."""
from __future__ import annotations

import subprocess
from types import SimpleNamespace

from sqlalchemy import create_engine, text

from server.engine import ai_copilot, arena_evolution
from server.engine.market_truth import _kv_write
from server.engine.strategy_four_lanes import ACTION_POOL_KEY, POOL_SCHEMA


def _mem_db():
    eng = create_engine("sqlite:///:memory:")
    with eng.begin() as conn:
        conn.execute(text("""
            CREATE TABLE sm_stock_kline (
                stock_code VARCHAR(16), trade_date VARCHAR(10), k_type INT, adjust_type INT,
                open REAL, high REAL, low REAL, close REAL, pre_close REAL,
                change_pct REAL, volume REAL, amount REAL
            )
        """))
        conn.execute(text("""
            CREATE TABLE sm_stock_capital_flow_daily (
                stock_code VARCHAR(16), trade_date VARCHAR(10), main_net_inflow REAL
            )
        """))
        conn.execute(text("""
            CREATE TABLE sm_stock_snapshot (
                stock_code VARCHAR(16) PRIMARY KEY, short_name VARCHAR(64), industry VARCHAR(64)
            )
        """))
        conn.execute(text("""
            CREATE TABLE st_strategy_center_config (
                strategy_key VARCHAR(128) PRIMARY KEY, enabled INT DEFAULT 0, base_weight REAL DEFAULT 0,
                config_json TEXT, version INT DEFAULT 1, updated_by VARCHAR(64), updated_at VARCHAR(32)
            )
        """))
        conn.execute(text("""
            CREATE TABLE st_scheduled_tasks (
                id INT PRIMARY KEY, task_name VARCHAR(128), enabled INT, last_run_status VARCHAR(32), last_run_at VARCHAR(32)
            )
        """))
    return eng


def test_local_agy_cli_copilot_invocation_and_fallback(monkeypatch):
    monkeypatch.delenv("PROBIGA_DISABLE_LOCAL_AGY", raising=False)
    monkeypatch.setattr(ai_copilot, "_resolve_agy_binary", lambda: r"C:\fake\agy.exe")

    def _ok_run(cmd, **kwargs):
        assert "--print" in cmd and "--disable-slash-commands" in cmd
        prompt_arg = cmd[cmd.index("--print") + 1]
        assert len(prompt_arg) <= ai_copilot._MAX_AGY_PROMPT_CHARS + 32
        return SimpleNamespace(returncode=0, stdout="【当下定性】本机大模型直出研判。", stderr="")

    monkeypatch.setattr(subprocess, "run", _ok_run)
    txt, src, mdl = ai_copilot.generate_local_llm_text("x" * 25000, system_instruction="sys")
    assert src == "antigravity"
    assert "本机大模型" in txt
    assert "Hydrogen" in mdl


def test_challenger_arena_parallel_entries_t2_vs_intraday_and_self_review(monkeypatch):
    from datetime import datetime as _dt
    from tests.test_unified_paper_causality import seed_paper_minutes

    eng = _mem_db()
    with eng.begin() as conn:
        for i in range(6):
            sc = f"60010{i}"
            conn.execute(text("INSERT INTO sm_stock_snapshot VALUES (:c, :n, '计算机')"), {"c": sc, "n": f"算力{i}"})
            conn.execute(text("INSERT INTO sm_stock_kline VALUES (:c, '2026-12-28', 1, 0, 10, 10, 10, 10, 10, 0.0, 100000, 1e8)"), {"c": sc})
            conn.execute(text("INSERT INTO sm_stock_kline VALUES (:c, '2026-12-29', 1, 0, 10.1, 10.6, 10.0, 10.5, 10.0, 5.0, 150000, 1.5e8)"), {"c": sc})
            conn.execute(text("INSERT INTO sm_stock_kline VALUES (:c, '2026-12-30', 1, 0, 10.5, 11.4, 10.4, 11.3, 10.5, 7.6, 180000, 1.9e8)"), {"c": sc})
            conn.execute(text("INSERT INTO sm_stock_capital_flow_daily VALUES (:c, '2026-12-29', 20000000)"), {"c": sc})
        # Seed one failed scheduled task so health_defects catches it transparently
        conn.execute(text("INSERT INTO st_scheduled_tasks VALUES (111, '国金QMT日线发布', 1, 'failed', '2026-12-29 17:49:30')"))

    # Yesterday (2026-12-28) main pool was empty -> today 12-29 rallies +5% -> slap-face must log missed opportunity!
    _kv_write(eng, ACTION_POOL_KEY, {"schema": POOL_SCHEMA, "by_date": {"2026-12-28": {"status": "READY", "trade_date": "2026-12-28", "flat_items": []}}}, updated_by="test")

    seed_paper_minutes(eng, {
        **{(sc, "2026-12-28"): (10, [10.01, 10]) for sc in ("600100", "600102")},
        **{(sc, "2026-12-29"): (10, [10.1] * 45 + [10.21, 10.50]) for sc in ("600100", "600101", "600102")},
        **{(sc, "2026-12-30"): (10.5, [10.52, 11.3]) for sc in ("600100", "600101", "600102")},
        ("600100", "2026-12-31"): (11.3, [11.35]),
    })
    # 1. Auction entries reserve but never fill at a known opening price.
    #    + Challenger C (steady defense: rejects missing vol20 and high vol20=5.2, accepts only vol20=2.5!)
    pool_auc = {
        "stage": "AUCTION_CONFIRMED", "trade_date": "2026-12-25",
        "auction_confirmed_at": "2026-12-28 09:26:10",
        "flat_items": [
            {"stock_code": "600100", "stock_name": "算力0", "industry": "计算机", "auction_status": "EXECUTABLE", "auction_open": 10.0, "vol20": 2.5},
            {"stock_code": "600102", "stock_name": "算力2高波", "industry": "计算机", "auction_status": "EXECUTABLE", "auction_open": 10.0, "vol20": 5.2},
            {"stock_code": "600103", "stock_name": "算力3缺波动", "industry": "计算机", "auction_status": "EXECUTABLE", "auction_open": 10.0},
        ]
    }
    pending = arena_evolution.sync_arena_challengers(
        eng,
        mode="auction",
        trade_date="2026-12-25",
        execution_date="2026-12-28",
        now_cn=_dt(2026, 12, 28, 9, 26, 20),
        action_pool=pool_auc,
        market_truth={"market_trend_20d": {"above_ma20": True}},
    )
    first = {r["key"]: r for r in pending["rows"]}["challenger_fast_t2"]
    assert len(first["pending_orders"]) == 2 and not first["open_count"] and first["cash"] == 50000
    assert sum(order["budget_yuan"] for order in first["pending_orders"]) <= first["cash"] * .70
    assert not pending["real_order_authority"] and not pending["automatic_real_order_submission"]

    # 2a. After-hours (18:08) intraday pulse MUST BE BLOCKED (zero look-ahead after 14:45!)
    lb_after = arena_evolution.sync_arena_challengers(
        eng,
        mode="intraday",
        trade_date="2026-12-28",
        execution_date="2026-12-29",
        intraday_pulse={
            "active": True,
            "trade_date": "2026-12-29",
            "contradicts_eod_cash": True,
            "metrics": {"up_pct": 62.0, "rebound_from_low_pct": 30.0},
            "watch_candidates": [{"stock_code": "600101", "stock_name": "算力1", "industry": "计算机", "live_price": 10.2, "live_change_pct": 2.0}],
        },
        now_cn=_dt(2026, 12, 29, 18, 8, 0),
    )
    assert {r["key"]: r for r in lb_after["rows"]}["challenger_intraday_rev"]["open_count"] == 0

    # 2b. Real trading-hours (10:15) intraday reversal pulse triggers Challenger B (catches 600101!)
    arena_evolution.sync_arena_challengers(
        eng,
        mode="intraday",
        trade_date="2026-12-28",
        execution_date="2026-12-29",
        intraday_pulse={
            "active": True,
            "trade_date": "2026-12-29",
            "contradicts_eod_cash": True,
            "metrics": {"up_pct": 62.0, "rebound_from_low_pct": 30.0},
            "watch_candidates": [{"stock_code": "600101", "stock_name": "算力1", "industry": "计算机", "live_price": 10.2, "live_change_pct": 2.0}],
        },
        now_cn=_dt(2026, 12, 29, 10, 15, 0),
    )

    # 3. The second close only sets a pending exit. It cannot sell at that same close.
    lb = arena_evolution.sync_arena_challengers(eng, mode="review", trade_date="2026-12-29",
                                                now_cn=_dt(2026, 12, 29, 18, 15))
    by_k = {r["key"]: r for r in lb["rows"]}
    fast = by_k["challenger_fast_t2"]
    assert fast["closed_count"] == 0 and fast["pending_exits"] == 2
    assert fast["open_positions"][0]["entry_price"] == 10.01
    assert by_k["challenger_steady_defense"]["open_count"] == 1
    assert by_k["challenger_steady_defense"]["open_positions"][0]["stock_code"] == "600100"
    rev = by_k["challenger_intraday_rev"]["open_positions"][0]
    assert rev["entry_at"] == "2026-12-29 10:16:00" and rev["entry_price"] == 10.21

    lb = arena_evolution.sync_arena_challengers(eng, mode="review", trade_date="2026-12-30",
                                                now_cn=_dt(2026, 12, 30, 18, 15))
    fast = {r["key"]: r for r in lb["rows"]}["challenger_fast_t2"]
    assert fast["closed_count"] == 2
    trade = fast["recent_closed"][0]
    assert trade["exit_reason"] == "T2_FAST_EXIT" and trade["exit_price"] == 10.52
    assert trade["exit_signal_at"] == "2026-12-29 15:00:00" and trade["exit_at"] == "2026-12-30 09:31:00"
    from server.common.research_execution_math import _execution_fee
    from server.engine.causal_replay import ACCOUNT
    assert fast["cash"] == round(50000 + sum(t["pnl_yuan"] for t in fast["recent_closed"]), 2)
    assert fast["cost_model"] == ACCOUNT and ACCOUNT["default_slippage_rate"] == .005
    for item in fast["recent_closed"]:
        buy = round(item["shares"] * item["entry_price"], 2)
        sell = round(item["shares"] * item["exit_price"], 2)
        assert item["entry_fee"] == round(_execution_fee(buy, account=ACCOUNT, sell=False), 2)
        assert item["exit_fee"] == round(_execution_fee(sell, account=ACCOUNT, sell=True), 2)
        assert item["pnl_yuan"] == round(sell - buy - item["entry_fee"] - item["exit_fee"], 2)

    # 4. The following session's close is for attribution only.
    monkeypatch.setattr(
        ai_copilot,
        "generate_local_llm_text",
        lambda prompt, **kw: ("【今日打脸复盘】检测踏空与卖飞。\n【暗病与数据体检】111号任务失败。\n【擂台对比观察】挑战者B捕捉盘中反转。\n【下一轮进化动作】继续跟踪。", "antigravity", "Gemini Hydrogen (Low)"),
    )
    sr = arena_evolution.run_daily_self_review(eng, trade_date="2026-12-31", allow_llm=True, force=True)
    assert sr["ai_source"] == "antigravity"
    assert any(x["stock_code"] == "600100" and x["missed_gain_pct"] >= 6.0 for x in sr["sold_too_early"])

    sr29 = arena_evolution.run_daily_self_review(eng, trade_date="2026-12-29", allow_llm=True, force=True)
    assert sr29["missed_opportunities"]  # Caught 12-28 empty -> 12-29 +5% rally!
    assert any("111" in d["area"] for d in sr29["health_defects"])


def test_arena_order_budgets_preserve_each_strategy_without_replenishing_cash():
    candidates = [{"stock_code": str(600100 + i), "industry": str(i), "auction_open": 10} for i in range(5)]
    for key, slots, cap in (("challenger_fast_t2", 4, 35000), ("challenger_intraday_rev", 2, 17500),
                            ("challenger_steady_defense", 2, 20000)):
        for cash in (50000, 3500):
            book = arena_evolution._default_book(key)
            book["cash"] = cash
            arena_evolution._freeze_entries(book, candidates, "2026-12-28 10:00:00",
                                             arena_evolution.CHALLENGER_SPECS[key])
            assert book["cash"] == cash
            if cash == 50000:
                assert len(book["pending_orders"]) == slots
            assert sum(o["budget_yuan"] for o in book["pending_orders"]) <= cash * cap / 50000


def test_arena_missing_confirmation_excludes_auction_books_from_observation_days():
    from datetime import datetime
    from tests.test_unified_paper_causality import seed_paper_minutes

    eng = _mem_db()
    seed_paper_minutes(eng, {("600100", "2026-12-28"): (10, [10])})
    pool = {"stage": "AUCTION_CONFIRMED", "trade_date": "2026-12-25",
            "flat_items": [{"stock_code": "600100", "auction_status": "EXECUTABLE", "auction_open": 10}]}
    snap = arena_evolution.sync_arena_challengers(
        eng, mode="auction", trade_date="2026-12-25", execution_date="2026-12-28", action_pool=pool,
        now_cn=datetime(2026, 12, 28, 9, 26, 20))
    assert not any(r["pending_orders"] for r in snap["rows"])
    reviewed = arena_evolution.sync_arena_challengers(
        eng, mode="review", trade_date="2026-12-28", now_cn=datetime(2026, 12, 28, 18))
    rows = {r["key"]: r for r in reviewed["rows"]}
    for key in ("challenger_fast_t2", "challenger_steady_defense"):
        assert rows[key]["auction_evidence"]["status"] == "BLOCKED"
        assert rows[key]["days_tracked"] == 0 and rows[key]["vs_champion_pct"] is None
    assert rows["challenger_intraday_rev"]["days_tracked"] == 1


def test_arena_hard_stop_persists_across_t1_and_locked_down_session():
    from datetime import datetime
    from tests.test_unified_paper_causality import seed_paper_minutes

    eng = _mem_db()
    seed_paper_minutes(eng, {
        ("600100", "2026-12-28"): (10, [10, 9.3, 10]),
        ("600100", "2026-12-29"): (10, [9]),
        ("600100", "2026-12-30"): (9, [8.1, 8.2, 9]),
    })
    pool = {"stage": "AUCTION_CONFIRMED", "trade_date": "2026-12-25",
            "auction_confirmed_at": "2026-12-28 09:26:10",
            "flat_items": [{"stock_code": "600100", "auction_status": "EXECUTABLE", "auction_open": 10}]}
    arena_evolution.sync_arena_challengers(
        eng, mode="auction", trade_date="2026-12-25", execution_date="2026-12-28", action_pool=pool,
        now_cn=datetime(2026, 12, 28, 9, 26, 30))

    def review(day):
        board = arena_evolution.sync_arena_challengers(
            eng, mode="review", trade_date=f"2026-12-{day}", now_cn=datetime(2026, 12, day, 18))
        return next(r for r in board["rows"] if r["key"] == "challenger_fast_t2")

    assert review(28)["pending_exits"] == 1
    locked = review(29)
    assert locked["closed_count"] == 0 and locked["open_positions"][0]["pending_exit"]["last_reason"] == "LIMIT_DOWN"
    closed = review(30)["recent_closed"][0]
    assert closed["exit_signal_at"] == "2026-12-28 09:32:00"
    assert closed["exit_at"] == "2026-12-30 09:32:00" and closed["exit_price"] == 8.2


def test_arena_preserves_entire_100k_book_and_starts_fresh_50k_accounts():
    from datetime import datetime
    from tests.test_unified_paper_causality import seed_paper_minutes

    eng = _mem_db()
    seed_paper_minutes(eng, {("600100", "2026-12-29"): (10, [10.1])})
    key = "challenger_fast_t2"
    previous = {
        "initial_capital": 100000, "cash": 0, "closed_trades": [{"exit_price": 2}],
        "last_trade_date": "2026-12-28", "last_review_date": "2026-12-28",
        "open_positions": [{"stock_code": "600100", "entry_date": "2026-12-28", "shares": 8000,
                            "entry_price": 9.8, "latest_price": 10, "hard_stop": 9, "cost_amount": 78458.8}],
    }
    previous["pending_orders"] = [{"stock_code": "600100", "shares": 200}]
    old = {"schema": "probiga.arena-challenger.v1", "books": {key: previous}, "updated_at": "2026-12-28"}
    _kv_write(eng, "_arena_challenger_ledger_v1", old, updated_by="test")
    arena_evolution.sync_arena_challengers(
        eng, mode="review", trade_date="2026-12-29", now_cn=datetime(2026, 12, 29, 18))
    assert arena_evolution._kv_read(eng, "_arena_challenger_ledger_v1") == old
    current = arena_evolution._kv_read(eng, arena_evolution.KEY_ARENA_LEDGER)
    assert len(current["books"]) == 3
    for state in current["books"].values():
        assert state["initial_capital"] == state["cash"] == 50000
        assert not state["closed_trades"] and not state["open_positions"] and not state["pending_orders"]


def test_windows_primary_scheduler_default_poll_seconds_is_60():
    from pathlib import Path

    src = Path("tools/run_primary_scheduler_windows.py").read_text(encoding="utf-8")
    assert 'os.environ.setdefault("API_SCHEDULER_POLL_SECONDS", "60")' in src


def test_site_wide_gemini_api_stock_diagnosis_and_wecom_use_local_agy(monkeypatch):
    from server.common import gemini_api
    from server.common.battle_chain_delivery import render_battle_chain_markdown
    from server.engine.solo_cockpit import diagnose_single_stock

    monkeypatch.delenv("PROBIGA_DISABLE_LOCAL_AGY", raising=False)
    monkeypatch.setattr(ai_copilot, "is_local_agy_available", lambda: True)
    monkeypatch.setattr(
        ai_copilot,
        "generate_local_llm_text",
        lambda prompt, **kw: ("【走势定性】放量上攻。\n【操作】沿5日线拿。\n【红线】破MA20止损。", "antigravity", "Gemini Hydrogen (Low)"),
    )
    # 1. gemini_api.generate_text seamlessly serves /ai-stock, /ai-general, ai-float & knowledge_base via local agy when enabled!
    monkeypatch.setenv("GEMINI_API_KEY", "test-key-enabled")
    from server.common.config import get_settings
    get_settings.cache_clear()
    try:
        assert gemini_api.is_gemini_configured() is True
        g_res = gemini_api.generate_text("分析一下三六零")
        assert g_res["model"] == "Gemini Hydrogen (Low)"
        assert "放量上攻" in g_res["text"]
    finally:
        get_settings.cache_clear()

    # 2. diagnose_single_stock(..., with_ai=True) attaches grounded AI verdict
    eng = _mem_db()
    with eng.begin() as conn:
        conn.execute(text("ALTER TABLE sm_stock_snapshot ADD COLUMN turnover_ratio REAL DEFAULT 3.0"))
        conn.execute(text("ALTER TABLE sm_stock_snapshot ADD COLUMN main_net_inflow REAL DEFAULT 50000000"))
        conn.execute(text("ALTER TABLE sm_stock_snapshot ADD COLUMN market_cap REAL DEFAULT 1e10"))
        conn.execute(text("INSERT INTO sm_stock_snapshot (stock_code, short_name, industry) VALUES ('601360', '三六零', '计算机')"))
        for i, d in enumerate(["2026-12-23", "2026-12-24", "2026-12-25", "2026-12-28", "2026-12-29"]):
            conn.execute(text("INSERT INTO sm_stock_kline VALUES ('601360', :d, 1, 0, 10, 10.6, 9.9, :c, 10, 3.0, 100000, 3e8)"), {"d": d, "c": 10.0 + i * 0.2})
    diag = diagnose_single_stock(eng, "601360", requested_date="2026-12-29", with_ai=True)
    assert diag["status"] == "ok"
    assert diag["ai_verdict"]["source"] == "antigravity"
    assert "放量上攻" in diag["ai_verdict"]["text"]

    # 3. WeCom review markdown embeds AI Daily Self-Review & Arena standings
    md = render_battle_chain_markdown(
        "review",
        market_truth={"trade_date": "2026-12-29", "applicable_trade_date": "2026-12-30", "metrics": {}, "no_trade_gate": {}, "sentiment": {}},
        self_review={
            "ai_model": "Gemini Hydrogen (Low)",
            "ai_diagnosis": "【今日打脸复盘】无明显偏差。",
            "arena_standings": [{"name": "🏆 擂主 · 自适应", "nav": 1.012, "cum_ret_pct": 1.2}],
        },
    )["markdown"]
    assert "AI 每日打脸自我复盘" in md
    assert "1.0120" in md


def test_stock_detail_light_promotes_newer_kline_and_live_ai_stamps_trade_date(monkeypatch):
    from server.api.routers import hot_data

    def _fake_read_sql(sql, params=None):
        if "FROM si_all_code" in sql:
            return [{"stock_code": "000948", "short_name": "南天信息", "exchange": "SZ", "list_date": "1999-10-14"}]
        if "FROM si_stock_plate_east" in sql:
            return [{"plate_name": "计算机"}]
        if "FROM si_stock_concept_east" in sql:
            return [{"name": "国产软件"}]
        if "FROM sm_stock_snapshot" in sql:
            return [{
                "price": 14.48, "close": 14.48, "change_pct": -0.62, "open": 14.8,
                "high": 14.85, "low": 14.3, "volume": 16770600, "amount": 242866355,
                "turnover_ratio": 4.2, "pre_close": 14.57, "market_cap": 5.7e9,
            }]
        if "FROM sm_stock_kline" in sql:
            return [
                {"trade_date": "2026-12-29", "open": 14.35, "close": 15.05, "high": 15.20, "low": 14.30, "volume": 25551100, "amount": 383581701, "change_pct": 3.94, "turnover_ratio": 6.4, "pre_close": 14.48},
                {"trade_date": "2026-12-28", "open": 14.80, "close": 14.48, "high": 14.85, "low": 14.30, "volume": 16770600, "amount": 242866355, "change_pct": -0.62, "turnover_ratio": 4.2, "pre_close": 14.57},
                {"trade_date": "2026-12-25", "open": 14.54, "close": 14.57, "high": 14.70, "low": 14.40, "volume": 17355700, "amount": 253187755, "change_pct": 0.14, "turnover_ratio": 4.4, "pre_close": 14.55},
                {"trade_date": "2026-12-24", "open": 14.26, "close": 14.55, "high": 14.65, "low": 14.20, "volume": 11868800, "amount": 171265677, "change_pct": 2.32, "turnover_ratio": 3.0, "pre_close": 14.22},
                {"trade_date": "2026-12-23", "open": 14.34, "close": 14.22, "high": 14.45, "low": 14.10, "volume": 9760900, "amount": 139758934, "change_pct": -1.46, "turnover_ratio": 2.5, "pre_close": 14.43},
                {"trade_date": "2026-12-22", "open": 14.40, "close": 14.43, "high": 14.50, "low": 14.20, "volume": 10000000, "amount": 144000000, "change_pct": 0.20, "turnover_ratio": 2.5, "pre_close": 14.40},
            ]
        if "FROM si_stock_shares" in sql:
            return [{"total_shares": 393000000, "list_a_shares": 390000000}]
        if "SELECT MAX(trade_date) AS d FROM sm_stock_capital_flow_daily" in sql:
            return [{"d": "2026-12-29"}]
        if "FROM sm_stock_capital_flow_daily WHERE stock_code = :c AND trade_date = :td" in sql:
            return [{"main_net_inflow": 45000000, "max_net_inflow": 30000000, "lg_net_inflow": 15000000, "mid_net_inflow": -10000000, "sm_net_inflow": -35000000, "data_source": "sina_l1"}]
        if "SELECT main_net_inflow FROM sm_stock_capital_flow_daily" in sql:
            return [{"main_net_inflow": 20000000}] * 5
        if "FROM si_stock_finance" in sql:
            return [{"basic_eps": 0.5, "net_asset_ps": 6.5, "report_date": "2026-09-30"}]
        if "FROM si_stock_holder" in sql:
            return []
        return []

    monkeypatch.setattr(hot_data, "_portfolio_close_trade_date", lambda: "2026-12-29")
    monkeypatch.setattr(hot_data, "_latest_date_not_after", lambda tbl, td: "2026-12-28")
    monkeypatch.setattr(hot_data, "_read_sql", _fake_read_sql)

    out = hot_data._load_stock_detail_payload("000948", mode="post_close", light=True)
    assert out["trade_date"] == "2026-12-29"
    assert out["quote_trade_date"] == "2026-12-29"
    assert out["quote_source"] == "kline"
    assert out["market"]["price"] == 15.05
    assert out["market"]["change_pct"] == 3.94
    assert out["market"]["volume_ratio"] > 1.5
    assert out["technical"]["ma"]["ma5"] == 14.57
    assert out["capital"]["flow_5d"] == 100000000.0

    monkeypatch.setattr("server.engine.ai_copilot.is_local_agy_available", lambda: True)
    monkeypatch.setattr(
        "server.engine.ai_copilot.generate_local_llm_text",
        lambda prompt, **kw: ("### 趋势判断\n2026-12-29放量上攻至15.05元。", "antigravity", "Gemini Hydrogen (Low)"),
    )
    ai = hot_data._generate_ai_analysis(
        "000948", "南天信息", out["market"], out["capital"], out["finance"],
        out["valuation"], out["technical"], "计算机", ["国产软件"],
        trade_date="2026-12-29",
        analysis_snapshot={"analysis_date": "2026-12-25", "conclusion": "旧快照"},
        prefer_snapshot=True,
    )
    assert ai["source"] == "antigravity"
    assert ai["analysis_date"] == "2026-12-29"
    assert "15.05" in ai["conclusion"]


def test_co_located_windows_qmt_ready_strict_checks(monkeypatch, tmp_path):
    from server.api import scheduler_runtime

    sha = "a" * 40
    eng = create_engine("sqlite+pysqlite:///:memory:")

    # Fails closed when opt-in env is absent
    monkeypatch.delenv("PROBIGA_CO_LOCATED_WINDOWS_QMT", raising=False)
    ok, reason = scheduler_runtime._co_located_windows_qmt_ready(eng, build_sha=sha)
    assert ok is False and reason == "not_co_located_mode"

    monkeypatch.setenv("PROBIGA_CO_LOCATED_WINDOWS_QMT", "1")
    monkeypatch.setenv("PROBIGA_CODE_ROOT", str(tmp_path))
    monkeypatch.setattr(scheduler_runtime.os, "name", "nt")
    monkeypatch.setattr(
        scheduler_runtime,
        "_verified_linux_activation_build",
        lambda conn, *, build_sha, expected_poll_seconds: (build_sha, "ready"),
    )

    # Fails closed when API real_order_authority is not False
    ok, reason = scheduler_runtime._co_located_windows_qmt_ready(
        eng,
        build_sha=sha,
        windows_git_identity_loader=lambda _r: (sha, True),
        health_loader=lambda: {
            "status": "ok",
            "automatic_real_order_submission": False,
            "real_order_authority": True,
            "release_revision": {"actual_git_sha": sha},
        },
    )
    assert ok is False and reason == "active_health_identity_mismatch"

    # Fails closed when API actual_git_sha differs
    ok, reason = scheduler_runtime._co_located_windows_qmt_ready(
        eng,
        build_sha=sha,
        windows_git_identity_loader=lambda _r: (sha, True),
        health_loader=lambda: {
            "status": "ok",
            "automatic_real_order_submission": False,
            "real_order_authority": False,
            "release_revision": {"actual_git_sha": "b" * 40},
        },
    )
    assert ok is False and reason == "active_health_identity_mismatch"

    # Passes when unauthenticated loopback /api/health omits release_revision (exact SHA still proven by checkout + primary receipt)
    ok, reason = scheduler_runtime._co_located_windows_qmt_ready(
        eng,
        build_sha=sha,
        windows_git_identity_loader=lambda _r: (sha, True),
        health_loader=lambda: {
            "status": "ok",
            "admin_auth_ready": True,
            "automatic_real_order_submission": False,
            "real_order_authority": False,
        },
    )
    assert ok is True and reason == "ready"

    # Passes only when clean checkout + healthy API matching SHA + real_order=False + co-located primary SHA match
    ok, reason = scheduler_runtime._co_located_windows_qmt_ready(
        eng,
        build_sha=sha,
        windows_git_identity_loader=lambda _r: (sha, True),
        health_loader=lambda: {
            "status": "ok",
            "automatic_real_order_submission": False,
            "real_order_authority": False,
            "release_revision": {"actual_git_sha": sha},
        },
    )
    assert ok is True and reason == "ready"


def test_validated_completed_stage_checkpoint_colocated_windows_qmt(monkeypatch):
    import hashlib
    import json
    import pytest
    from server.common import daily_delivery_control as ddc
    from server.api import scheduler_runtime

    sha = "c" * 40
    run_uid = "d" * 32
    replay = '{"status":"PASS"}'
    input_root = hashlib.sha256(replay.encode("utf-8")).hexdigest()
    core = {
        "schema": ddc.SCHEDULER_VALIDATION_EVIDENCE_SCHEMA,
        "run_uid": run_uid,
        "task_type": "qmt_stock_daily_canonical",
        "build_sha": sha,
        "contract_release_id": sha,
        "target_trade_date": "2026-12-29",
        "status": "success",
        "exit_code": 0,
        "validation_checked": True,
        "validation_ok": True,
        "replay_output": replay,
        "replay_output_sha256": input_root,
        "input_receipt_root_sha256": input_root,
    }
    checkpoint = {**core, "evidence_sha256": ddc.canonical_sha256(core)}
    attempt = {
        "scheduler_run_uid": run_uid,
        "status": "SUCCESS",
        "input_root_sha256": input_root,
        "checkpoint_json": json.dumps(checkpoint, sort_keys=True, separators=(",", ":")),
    }
    session = {"release_id": sha, "trade_date": "2026-12-29"}
    eng = create_engine("sqlite+pysqlite:///:memory:")

    monkeypatch.setenv("PROBIGA_DEPLOYMENT_MODE", "production")
    monkeypatch.setattr(ddc, "load_component_attestation", lambda conn, s: (_ for _ in ()).throw(RuntimeError("no linux manifest")))
    monkeypatch.setattr(ddc.os, "name", "nt")

    # Without opt-in env, strictly raises DailyDeliveryFenceLost
    monkeypatch.delenv("PROBIGA_CO_LOCATED_WINDOWS_QMT", raising=False)
    with pytest.raises(ddc.DailyDeliveryFenceLost):
        ddc._validated_completed_stage_checkpoint(attempt, session=session, stage_name="qmt_stock_daily_canonical", engine=eng)

    # With co-located opt-in AND matching verified primary build, passes!
    monkeypatch.setenv("PROBIGA_CO_LOCATED_WINDOWS_QMT", "1")
    monkeypatch.setattr(
        scheduler_runtime,
        "_verified_linux_activation_build",
        lambda conn, *, build_sha, expected_poll_seconds: (build_sha, "ready"),
    )
    verified = ddc._validated_completed_stage_checkpoint(
        attempt, session=session, stage_name="qmt_stock_daily_canonical", engine=eng,
    )
    assert verified["build_sha"] == sha


def test_p0_2_ai_copilot_and_gemini_api_never_recurse_and_honor_local_agy_env(monkeypatch, request):
    """P0-2: generate_local_llm_text <-> gemini_api.generate_text must never infinitely recurse,
    and gemini_api falls back to local agy when PROBIGA_LOCAL_AGY_FALLBACK=1 even without GEMINI_API_KEY."""
    import pytest
    import subprocess as _sp
    from server.common import gemini_api
    from server.common.config import get_settings
    from server.engine import ai_copilot
    # Each leg changes credentials in-process. Reload the same settings a new CLI process sees.
    request.addfinalizer(get_settings.cache_clear)

    # 1. When local agy fails and GEMINI_API_KEY is configured (but SDK fails), must raise cleanly (NOT RecursionError!)
    monkeypatch.setenv("GEMINI_API_KEY", "test-fake-key")
    monkeypatch.delenv("DEEPSEEK_API_KEY", raising=False)
    monkeypatch.setenv("PROBIGA_LOCAL_AGY_FALLBACK", "1")
    get_settings.cache_clear()
    monkeypatch.setattr(ai_copilot, "_resolve_agy_binary", lambda: "/fake/agy")
    monkeypatch.setattr(
        _sp,
        "run",
        lambda *_a, **_kw: _sp.CompletedProcess(args=["agy"], returncode=1, stdout="", stderr="agy offline"),
    )
    monkeypatch.setattr(
        gemini_api,
        "_build_client",
        lambda **_kw: (_ for _ in ()).throw(RuntimeError("sdk unreachable")),
    )
    with pytest.raises(RuntimeError, match="AGY:agy offline / Gemini:RuntimeError"):
        ai_copilot.generate_local_llm_text("ping", timeout_sec=5, max_tokens=128)

    # 2. When GEMINI_API_KEY is unset and PROBIGA_LOCAL_AGY_FALLBACK=1, gemini_api uses local agy
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    get_settings.cache_clear()
    calls = []
    monkeypatch.setattr(ai_copilot, "is_local_agy_available", lambda: True)
    monkeypatch.setattr(
        ai_copilot,
        "generate_local_llm_text",
        lambda prompt, *, system_instruction="", timeout_sec=45, max_tokens=1200, allow_remote_fallback=True: (
            calls.append((prompt, timeout_sec, allow_remote_fallback)) or ("local-ok", "antigravity", "gemini-hydrogen")
        ),
    )
    monkeypatch.setattr(gemini_api, "record_gemini_usage", lambda **_kw: None)
    out = gemini_api.generate_text("hello", timeout_seconds=20)
    assert out["text"] == "local-ok"
    assert out["model"] == "gemini-hydrogen"
    assert calls and calls[0] == ("hello", 20, False)


def test_p0_3_challenger_b_uses_diverged_from_plan_and_blocks_no_live_fills(monkeypatch):
    """P0-3: Challenger B reads pulse.diverged_from_plan/regime_code and never fills on NO_LIVE/None live_change_pct."""
    from server.engine import arena_evolution as ae

    eng = _mem_db()
    with eng.begin() as conn:
        conn.exec_driver_sql(
            "INSERT INTO sm_stock_kline (stock_code, trade_date, k_type, adjust_type, open, high, low, close, pre_close, change_pct, volume, amount) "
            "VALUES ('600152', '2026-12-29', 1, 0, 7.0, 7.30, 6.95, 7.20, 7.02, 2.5, 100000, 72000000)"
        )
    monkeypatch.setattr(
        "server.engine.solo_risk_guard.get_unified_paper_ledger_summary",
        lambda _c: {"total_equity": 100000.0, "open_positions": [], "closed_trades_count": 0, "recent_closed_trades": []},
    )
    from datetime import datetime as _dt
    live_morning = _dt(2026, 12, 29, 10, 15, tzinfo=ae._CN_TZ)

    # 1. NO_LIVE / live_change_pct=None candidate MUST NOT fill
    pulse_no_live = {
        "active": True,
        "trade_date": "2026-12-29",
        "diverged_from_plan": True,
        "regime_code": "INTRADAY_REVERSAL",
        "metrics": {"up_pct": 62.0, "rebound_from_low_pct": 18.0},
        "watch_candidates": [
            {"stock_code": "600152", "stock_name": "维科技术", "industry": "电力设备",
             "live_price": 7.20, "live_change_pct": None, "watch_status": "NO_LIVE"},
        ],
    }
    ae.sync_arena_challengers(
        eng,
        mode="intraday",
        trade_date="2026-12-29",
        execution_date="2026-12-29",
        intraday_pulse=pulse_no_live,
        now_cn=live_morning,
    )
    saved = ae._kv_read(eng, ae.KEY_ARENA_LEDGER)
    assert saved["books"]["challenger_intraday_rev"]["open_positions"] == []

    # 2. A valid pulse queues an order. Only the subsequent minute can fill.
    pulse_ready = {
        **pulse_no_live,
        "watch_candidates": [
            {"stock_code": "600152", "stock_name": "维科技术", "industry": "电力设备",
             "live_price": 7.25, "live_change_pct": 2.8, "watch_status": "WATCH_READY"},
        ],
    }
    ae.sync_arena_challengers(
        eng,
        mode="intraday",
        trade_date="2026-12-29",
        execution_date="2026-12-29",
        intraday_pulse=pulse_ready,
        now_cn=live_morning,
    )
    saved2 = ae._kv_read(eng, ae.KEY_ARENA_LEDGER)
    book = saved2["books"]["challenger_intraday_rev"]
    assert not book["open_positions"] and book["pending_orders"][0]["stock_code"] == "600152"
    from tests.test_unified_paper_causality import seed_paper_minutes

    seed_paper_minutes(eng, {("600152", "2026-12-29"): (7.02, [7.01] * 45 + [7.18, 7.20])})
    with eng.begin() as conn:
        conn.exec_driver_sql("UPDATE sm_stock_minute SET quality_status='BAD' WHERE trade_time LIKE '%10:16:00'")
    def settle():
        board = ae.sync_arena_challengers(eng, mode="review", trade_date="2026-12-29", now_cn=_dt(2026, 12, 29, 18))
        return next(r for r in board["rows"] if r["key"] == "challenger_intraday_rev")
    blocked = settle()
    assert blocked["review_status"] == "BLOCKED" and blocked["pending_orders"] == book["pending_orders"]
    with eng.begin() as conn:
        conn.exec_driver_sql("UPDATE sm_stock_minute SET quality_status='VERIFIED'")
    result = settle()
    assert result["open_positions"][0]["entry_price"] == 7.18 and result == settle()


def test_p0_4_arena_leaderboard_reads_champion_closed_trades_count(monkeypatch):
    """P0-4: Champion row in build_arena_leaderboard must report closed_trades_count & recent_closed_trades win rate."""
    from server.engine import arena_evolution as ae

    eng = _mem_db()

    monkeypatch.setattr(
        "server.engine.solo_risk_guard.get_unified_paper_ledger_summary",
        lambda _eng: {
            "total_equity": 108000.0,
            "total_return_pct": 8.0,
            "open_count": 1,
            "closed_trades_count": 3,
            "recent_closed_trades": [
                {"stock_code": "600152", "pnl_pct": 5.2},
                {"stock_code": "600843", "pnl_pct": -1.5},
                {"stock_code": "600201", "pnl_pct": 3.8},
            ],
            "nav_history": [{"trade_date": "2026-12-28", "equity": 100000.0}, {"trade_date": "2026-12-29", "equity": 108000.0}],
        },
    )
    board = ae.build_arena_leaderboard(eng)
    champ = next(r for r in board["rows"] if r["key"] == "champion_adaptive_v2")
    assert champ["closed_count"] == 3
    assert champ["win_rate_pct"] == 66.7


def test_p0_5_qmt_announcement_pit_colocated_windows_verification(monkeypatch):
    """P0-5: Co-located Windows QMT mode verifies schema via exact_hidden + contract hash when triggers are invisible to probiga_runtime."""
    from server.api import scheduler_runtime
    from server.common import pit_facts, qmt_announcement_pit as qpit

    sha = "e" * 40
    eng = create_engine("sqlite+pysqlite:///:memory:")
    expected_hash = pit_facts.canonical_hash(
        {
            "tables": pit_facts.PIT_FACT_TABLE_DDLS,
            "triggers": pit_facts.PIT_FACT_TRIGGER_STATEMENTS,
            "required_columns": {k: sorted(v) for k, v in pit_facts._REQUIRED_COLUMNS.items()},
        }
    )
    monkeypatch.setattr(qpit.os, "name", "nt")
    monkeypatch.setenv("PROBIGA_DEPLOYMENT_MODE", "production")
    monkeypatch.setenv("PROBIGA_CO_LOCATED_WINDOWS_QMT", "1")
    monkeypatch.setenv("PROBIGA_BUILD_COMMIT_SHA", sha)
    monkeypatch.setattr(
        pit_facts,
        "pit_fact_schema_health",
        lambda _conn: {
            "schema": "probiga.pit-fact-schema-health.v1",
            "status": "NOT_READY",
            "valid": False,
            "table_count": 3,
            "trigger_count": 0,
            "missing_tables": [],
            "missing_columns": {},
            "missing_triggers": list(pit_facts.PIT_FACT_TRIGGER_STATEMENTS),
            "contract_hash": expected_hash,
        },
    )
    monkeypatch.setattr(
        scheduler_runtime,
        "_verified_linux_activation_build",
        lambda conn, *, build_sha, expected_poll_seconds: (build_sha, "ready"),
    )
    # Must NOT raise QMTAnnouncementBlocked under co-located Windows QMT mode (without needing strategy_governance/PROBIGA_RELEASE_TREE_SHA256)
    qpit._assert_pit_fact_schema_prepared(eng)


def test_p1_6_stock_detail_intraday_live_quote_and_stale_snapshot_merge(monkeypatch):
    """P1-6: Intraday light mode reads sm_stock_current (not stale close) and stale snapshot never overwrites live AI."""
    from server.api.routers import hot_data

    # 1. Stale analysis_snapshot must NOT overwrite live AI analysis with old action/scores
    merged = hot_data._merge_ai_analysis_with_snapshot(
        {"conclusion": "实时AI分析结论", "source": "antigravity", "analysis_date": "2026-12-29"},
        "000948",
        "南天信息",
        {"price": 15.05},
        {},
        trade_date="2026-12-29",
        analysis_snapshot={
            "analysis_date": "2026-12-25",
            "action": "OLD_BUY",
            "total_score": 88,
            "recommend_status": "ALLOW",
        },
    )
    assert merged["source"] == "antigravity"
    assert merged["analysis_date"] == "2026-12-29"
    assert merged.get("snapshot_stale") is True
    assert "action" not in merged
    assert "score" not in merged

    # 2. Intraday light mode uses sm_stock_current when fresh for today, and queries capital flow with stock_code=:c
    seen_flow_sql = []
    today_iso = hot_data.datetime.now(hot_data.timezone(hot_data.timedelta(hours=8))).date().isoformat()

    def _fake_read_sql(sql, params=None):
        if "SELECT MAX(trade_date) AS d FROM sm_stock_capital_flow_daily" in sql:
            seen_flow_sql.append((sql, params))
            return [{"d": "2026-12-29"}]
        if "FROM sm_stock_current" in sql:
            return [{"price": 15.55, "change": 0.50, "change_pct": 3.32, "volume": 120000, "amount": 186000000, "snapshot_at": f"{today_iso} 10:15:00"}]
        if "FROM si_all_code" in sql:
            return [{"stock_code": "000948", "short_name": "南天信息", "exchange": "SZ", "list_date": "1999-10-14"}]
        return []

    monkeypatch.setattr(hot_data, "_portfolio_close_trade_date", lambda: "2026-12-29")
    monkeypatch.setattr(hot_data, "_latest_date_not_after", lambda *_a, **_kw: "2026-12-25")
    monkeypatch.setattr(hot_data, "_read_sql", _fake_read_sql)

    payload = hot_data._load_stock_detail_payload("000948", mode="intraday", light=True)
    assert payload["quote_source"] == "current"
    assert payload["quote_status"] == "fresh"
    assert payload["market"]["price"] == 15.55
    assert seen_flow_sql and "stock_code = :c" in seen_flow_sql[0][0]


def test_p1_10_external_market_evening_partial_exit_and_catchup_lane():
    """P1-10: Refresh script exits 0 on high-coverage PARTIAL (>=35 + core) and evening task is in catchup + delivery lane."""
    from server.api import scheduler_runtime as sr
    from tools import refresh_external_market_context as ext

    assert "strategy_external_market_evening" in sr.CRITICAL_CRON_CATCHUP_TASK_TYPES
    assert "strategy_external_market_evening" in sr.USER_DELIVERY_LANE_TASK_TYPES
    assert "strategy_external_market_snapshot" in sr.USER_DELIVERY_LANE_TASK_TYPES

    assert ext._observation_exit_code({"status": "COMPLETE", "available_count": 41, "missing_symbols": []}) == 0
    assert ext._observation_exit_code({"status": "PARTIAL", "available_count": 39, "missing_symbols": ["taiwan_semiconductor", "brent"]}) == 0
    assert ext._observation_exit_code({"status": "PARTIAL", "available_count": 20, "missing_symbols": ["nasdaq"]}) == 3
    assert ext._observation_exit_code({
        "status": "PARTIAL",
        "available_count": 35,
        "missing_symbols": ["nasdaq", "sp500", "dow", "nikkei", "kospi", "hang_seng", "taiwan"],
    }) == 3


def test_p1_13_local_release_health_attaches_admin_token_on_loopback(monkeypatch):
    """P1-13: _load_local_release_health attaches X-ProBigA-Admin-Token on loopback when configured."""
    from server.api import scheduler_runtime as sr

    captured_headers = {}

    class _FakeResp:
        headers = {}

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def read(self, _n=-1):
            return b'{"status":"ok"}'

    def _fake_urlopen(req, timeout=5):
        captured_headers.update(dict(req.header_items()))
        return _FakeResp()

    monkeypatch.setenv("PROBIGA_LOCAL_HEALTH_URL", "http://127.0.0.1:18000/api/health")
    monkeypatch.setenv("PROBIGA_ADMIN_TOKEN", "test-secret-token")
    monkeypatch.setattr(sr, "urlopen", _fake_urlopen)

    out = sr._load_local_release_health(timeout_seconds=3)
    assert out == {"status": "ok"}
    assert captured_headers.get("X-probiga-admin-token") == "test-secret-token"


def test_v3_1_windows_lease_retries_colocated_transient_activation(monkeypatch):
    """v3 #1: _WindowsSchedulerLease must treat co-located transient activation errors as retryable."""
    from server.api import scheduler_runtime as sr

    monkeypatch.setattr(sr.os, "name", "nt")
    monkeypatch.setenv("PROBIGA_CO_LOCATED_WINDOWS_QMT", "1")
    assert sr._WindowsSchedulerLease._is_retryable_reason(
        "scheduler_lease_activation_unavailable:active_health_unavailable:URLError"
    )
    assert sr._WindowsSchedulerLease._is_retryable_reason(
        "scheduler_lease_activation_unavailable:linux_active_lease_unavailable"
    )
    # Non-transient SHA mismatch must NEVER be retryable
    assert not sr._WindowsSchedulerLease._is_retryable_reason(
        "scheduler_lease_activation_unavailable:active_health_identity_mismatch"
    )


def test_v3_2_hot_fused_never_self_deadlocks_after_upstream_retry():
    """v3 #2: _strategy_pipeline_dependencies_ready filters out hot_fused's own earlier run."""
    from datetime import datetime as _dt
    from server.api import scheduler_runtime as sr

    eng = create_engine("sqlite:///:memory:")
    with eng.begin() as conn:
        conn.exec_driver_sql(
            "CREATE TABLE st_scheduled_tasks ("
            "id INT PRIMARY KEY, task_type VARCHAR(64), enabled INT, "
            "last_run_status VARCHAR(32), last_triggered_at VARCHAR(32), last_run_output TEXT)"
        )
        conn.exec_driver_sql(
            "INSERT INTO st_scheduled_tasks VALUES "
            "(5, 'hot_rank_ths', 1, 'success', '2026-12-29 20:57:51', ''),"
            "(6, 'hot_pop_east', 1, 'success', '2026-12-29 21:13:44', ''),"
            "(7, 'hot_fused', 1, 'success', '2026-12-29 17:20:00', '')"
        )
    ready, reason = sr._strategy_pipeline_dependencies_ready(
        {"id": 7, "task_type": "hot_fused"},
        eng,
        _dt(2026, 12, 29, 21, 30, 0),
    )
    assert (ready, reason) == (True, "ready")


def test_v3_3_release_evidence_accepts_scheduled_target_trade_date():
    """v3 #3: Ordinary scheduled run with target_trade_date satisfies exact-build evidence check."""
    import hashlib
    import json
    from server.api import scheduler_runtime as sr

    sha = "a" * 40
    run_uid = "b" * 32
    replay = '{"status":"PASS"}'
    replay_sha = hashlib.sha256(replay.encode("utf-8")).hexdigest()
    core = {
        "schema": "probiga.scheduler-validation-evidence.v1",
        "run_uid": run_uid,
        "task_id": 115,
        "task_type": "target_turnover_snapshot",
        "build_sha": sha,
        "status": "success",
        "exit_code": 0,
        "validation_checked": True,
        "validation_ok": True,
        "target_trade_date": "2026-12-29",
        "machine_output_sha256": replay_sha,
        "replay_output": replay,
        "replay_output_sha256": replay_sha,
    }
    ev = {**core, "evidence_sha256": hashlib.sha256(json.dumps(core, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()}
    row = {
        "id": 115,
        "task_type": "target_turnover_snapshot",
        "_release_terminal_run_uid": run_uid,
        "_release_terminal_exit_code": 0,
        "_release_terminal_status": "success",
        "_release_terminal_build_sha": sha,
        "_release_terminal_output": json.dumps(ev, sort_keys=True),
        "_release_expected_target_required": True,
        "_release_expected_target_available": True,
        "_release_expected_target_date": "2026-12-29",
    }
    assert sr._release_history_evidence_valid(row, sha) is True


def test_v3_5_and_9_auction_light_standby_and_shadow_upgrade():
    """v3 #5 & #9: domestic_mainline waits for market_open_up_pct; shadow ledger upgrades STANDBY with 09:26 open."""
    from server.engine import solo_cockpit, solo_risk_guard

    st = solo_cockpit.evaluate_auction_light(
        track="DRAGON",
        prev_close=10.0,
        live_open=10.2,
        live_price=10.2,
        is_same_day_live=True,
        verified=True,
        requires_market_open_up_pct=50.0,
        market_open_up_pct=None,
    )
    assert st["code"] == "STANDBY"

    st_ok = solo_cockpit.evaluate_auction_light(
        track="DRAGON",
        prev_close=10.0,
        live_open=10.2,
        live_price=10.2,
        is_same_day_live=True,
        verified=True,
        requires_market_open_up_pct=50.0,
        market_open_up_pct=62.0,
    )
    assert st_ok["code"] == "GREEN"

    eng = _mem_db()
    p1 = {
        "trade_date": "2026-12-29",
        "playbooks": {"dragons": [{"stock_code": "600152", "stock_name": "维科技术", "close": 7.1, "auction_light": {"code": "STANDBY"}}], "pullbacks": []},
    }
    assert solo_risk_guard.record_shadow_snapshot(eng, p1)["recorded"] == 1
    p2 = {
        "trade_date": "2026-12-29",
        "playbooks": {"dragons": [{"stock_code": "600152", "stock_name": "维科技术", "close": 7.1, "auction_open": 7.25, "auction_light": {"code": "GREEN", "live_open": 7.25}}], "pullbacks": []},
    }
    assert solo_risk_guard.record_shadow_snapshot(eng, p2)["recorded"] == 1
    from server.engine.gj_live_broker import _kv_get
    with eng.connect() as conn:
        rows = _kv_get(conn, solo_risk_guard.KEY_SHADOW_LEDGER, [])
    assert len(rows) == 1 and rows[0]["auction_open"] == 7.25 and rows[0]["auction_light"] == "GREEN"


def test_v3_6_and_7_stock_detail_ai_cache_and_deepseek_no_forced_copilot_prompt(monkeypatch):
    """v3 #6 & #7: _generate_ai_analysis caches per (code, td, holding) and _call_deepseek_chat never forces _SYSTEM_PROMPT."""
    import json
    from server.api.routers import hot_data
    from server.engine import ai_copilot

    # 1. _call_deepseek_chat omits system message when system_instruction is empty
    captured_body = {}

    class _FakeResp:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def read(self):
            return json.dumps({"choices": [{"message": {"content": "ok"}}]}).encode("utf-8")

    def _fake_urlopen(req, timeout=12.0):
        captured_body.update(json.loads(req.data.decode("utf-8")))
        return _FakeResp()

    monkeypatch.setenv("DEEPSEEK_API_KEY", "sk-test")
    monkeypatch.setattr("urllib.request.urlopen", _fake_urlopen)
    txt, _mdl = ai_copilot._call_deepseek_chat("analyze 000948", system_instruction="")
    assert txt == "ok"
    assert all(m.get("role") != "system" for m in captured_body.get("messages") or [])

    # 2. _generate_ai_analysis hits dedicated AI cache on second call
    llm_calls = []
    monkeypatch.setattr(ai_copilot, "is_local_agy_available", lambda: True)
    monkeypatch.setattr(
        ai_copilot,
        "generate_local_llm_text",
        lambda prompt, **kw: llm_calls.append(1) or ("### 趋势判断\n强势", "antigravity", "gemini-hydrogen"),
    )
    hot_data._cache_drop_prefix("stock_detail_ai:000948:2026-12-29:")
    r1 = hot_data._generate_ai_analysis("000948", "南天信息", {"price": 15.05}, {}, {}, {}, {}, "IT", [], None, trade_date="2026-12-29", mode="post_close")
    r2 = hot_data._generate_ai_analysis("000948", "南天信息", {"price": 15.15}, {}, {}, {}, {}, "IT", [], None, trade_date="2026-12-29", mode="post_close")
    assert len(llm_calls) == 1
    assert r1["conclusion"] == r2["conclusion"]
    # v4 #8: distinct market mode (intraday vs post_close) must not reuse stale intraday AI cache
    r3 = hot_data._generate_ai_analysis("000948", "南天信息", {"price": 15.20}, {}, {}, {}, {}, "IT", [], None, trade_date="2026-12-29", mode="intraday")
    assert len(llm_calls) == 2
    assert r3["conclusion"] == r1["conclusion"]


def test_v3_8_ai_screen_sql_lexer_blocks_all_bypasses():
    """v3 #8: Lexer blocks parenthesized table factors, comma joins, backslash literal desync, and UNION."""
    import pytest
    from server.api.routers.hot_data import _validate_ai_screen_sql

    good = _validate_ai_screen_sql(
        "SELECT k.stock_code, c.short_name FROM sm_stock_kline k "
        "JOIN si_all_code c ON k.stock_code = c.stock_code "
        "WHERE k.k_type = 1 AND k.adjust_type = 0 AND k.trade_date = :d "
        "ORDER BY k.change_pct DESC LIMIT 10"
    )
    assert "MAX_EXECUTION_TIME(10000)" in good

    for bad_sql in (
        "SELECT * FROM sm_stock_kline JOIN (st_admin_users) ON 1=1",
        "SELECT * FROM (SELECT 1) t, st_admin_users",
        "SELECT * FROM sm_stock_kline JOIN si_all_code ON 1=1, st_admin_users",
        "SELECT * FROM sm_stock_kline WHERE short_name='\\\\' UNION SELECT password_hash FROM st_admin_users -- '",
        "SELECT * FROM sm_stock_kline UNION ALL SELECT * FROM sm_stock_kline",
        "SELECT * FROM probiga.sm_stock_kline",
    ):
        with pytest.raises(ValueError):
            _validate_ai_screen_sql(bad_sql)


def test_v3_14_and_18_premarket_non_trading_skip_and_ext_core_min3():
    """v3 #14 & #18: recommend_premarket_refresh in NON_TRADING_DAY_SKIP_TYPES; evening external needs >=3 core markets."""
    from server.api import scheduler_runtime as sr
    from tools import refresh_external_market_context as ext

    assert "recommend_premarket_refresh" in sr.NON_TRADING_DAY_SKIP_TYPES
    assert ext._observation_exit_code({
        "status": "PARTIAL",
        "available_count": 35,
        "missing_symbols": ["nasdaq", "sp500", "dow", "nikkei", "kospi", "hang_seng"],  # only 1 core (taiwan)
    }) == 3
    assert ext._observation_exit_code({
        "status": "PARTIAL",
        "available_count": 37,
        "missing_symbols": ["nasdaq", "sp500", "dow", "kospi"],  # 3 core present (nikkei, hang_seng, taiwan)
    }) == 0


def test_v4_sql_lexer_blocks_backtick_and_window_aliases_and_supports_offset():
    """v4 #4, #10, #17: block backtick/window alias comma-join bypasses, @@var/DATABASE(), allow EXTRACT/REPLACE/LIMIT OFFSET."""
    import pytest
    from server.api.routers.hot_data import _validate_ai_screen_sql

    for bad_sql in (
        "SELECT * FROM sm_stock_kline window, st_strategy_center_config",
        "SELECT * FROM sm_stock_kline `where`, st_strategy_center_config",
        "SELECT * FROM sm_stock_kline `limit`, other_db.secrets",
        "SELECT * FROM sm_stock_kline AS where, st_strategy_center_config",
        "SELECT @@version FROM sm_stock_kline",
        "SELECT DATABASE() FROM sm_stock_kline",
        "SELECT CURRENT_USER FROM sm_stock_kline",
    ):
        with pytest.raises(ValueError):
            _validate_ai_screen_sql(bad_sql)

    q_offset = _validate_ai_screen_sql(
        "SELECT stock_code, REPLACE(stock_code, '0', 'x'), EXTRACT(MONTH FROM trade_date) "
        "FROM `sm_stock_kline` WHERE trade_date='2026-12-29' LIMIT 10 OFFSET 0",
        max_limit=20,
    )
    assert q_offset.endswith("LIMIT 10 OFFSET 0")
    q_clamped = _validate_ai_screen_sql(
        "SELECT stock_code FROM sm_stock_kline LIMIT 100 OFFSET 5",
        max_limit=20,
    )
    assert q_clamped.endswith("LIMIT 20 OFFSET 5")


def test_v4_announcement_resource_block_triggers_cninfo_fallback():
    """v4 #5: BigQmtResourceBlocked / QMT_HISTORY_RESOURCE_PRESSURE triggers clean CNInfo fallback."""
    from integrations.bigqmt.spool import BigQmtResourceBlocked
    from server.common.qmt_announcement_pit import (
        ANNOUNCEMENT_FALLBACK_REASON_CODES,
        _explicit_qmt_unavailability_reason,
    )
    from tools.qmt_announcement_task_contract import QMT_ANNOUNCEMENT_FALLBACK_REASON_CODES

    exc = BigQmtResourceBlocked('Big QMT announcement blocked: QMT_HISTORY_RESOURCE_PRESSURE: {"blocked_reasons":["AVAILABLE_PHYSICAL"]}')
    reason = _explicit_qmt_unavailability_reason(exc)
    assert reason == "QMT_ANNOUNCEMENT_RESOURCE_BLOCKED"
    assert reason in ANNOUNCEMENT_FALLBACK_REASON_CODES
    assert ANNOUNCEMENT_FALLBACK_REASON_CODES == QMT_ANNOUNCEMENT_FALLBACK_REASON_CODES


def test_v4_colocated_lease_retries_across_authorized_window_and_startup(monkeypatch):
    """v4 #6: co-located transient activation outage retries beyond MAX_ATTEMPTS while authorized_until holds, and start() retries."""
    import threading
    import time
    from server.api import scheduler_runtime as sr

    class _DoneStub:
        def __init__(self, max_waits=20):
            self.calls = 0
            self.max_waits = max_waits

        def wait(self, timeout=None):
            self.calls += 1
            return self.calls > self.max_waits

        def is_set(self):
            return False

    shutdowns = []
    monkeypatch.setenv("PROBIGA_CO_LOCATED_WINDOWS_QMT", "1")
    monkeypatch.setattr(sr, "begin_scheduler_shutdown", lambda: shutdowns.append(True))
    lease = object.__new__(sr._WindowsSchedulerLease)
    lease.done = _DoneStub(20)
    lease.stop_event = threading.Event()
    lease.lost = threading.Event()
    lease.verified = threading.Event()
    lease.verified.set()
    lease.interval_seconds = 0.001
    lease.cycle_seconds = 30.0
    lease.authorized_until = time.monotonic() + 60.0
    lease._last_cycle_evidence_json = "{}"
    transient = sr.SchedulerOwnerLeaseLost("scheduler_lease_activation_unavailable:linux_active_lease_unavailable")
    outcomes = [transient] * 6 + [True]
    calls = []

    def _cycle():
        calls.append(len(calls) + 1)
        r = outcomes.pop(0) if outcomes else True
        if isinstance(r, BaseException):
            raise r
        return True

    lease._cycle = _cycle
    lease._run()
    assert len(calls) >= 7
    assert shutdowns == []
    assert not lease.lost.is_set()


def test_v4_pit_coverage_replay_after_interleaved_writer_is_idempotent():
    """v4 live incident root cause: replaying an earlier batch after #136 interleaved never duplicates or corrupts known_at chain."""
    from datetime import datetime
    from sqlalchemy import create_engine, text
    from server.common.pit_facts import (
        EVENT_FALLBACK_REASON_CODES,
        PIT_AVAILABLE,
        QMT_EVENT_SOURCE,
        append_source_coverage,
        canonical_hash,
        ensure_pit_fact_schema,
        load_event_facts,
    )

    assert "QMT_ANNOUNCEMENT_RESOURCE_BLOCKED" in EVENT_FALLBACK_REASON_CODES
    eng = create_engine("sqlite+pysqlite:///:memory:", future=True)
    ensure_pit_fact_schema(eng)
    empty_resp_hash = canonical_hash({"schema": "probiga.pit-event-source-response.v1", "rows": []})

    def _ev(cutoff: datetime, known: datetime, batch_tag: str) -> dict:
        return {
            "schema": "probiga.qmt-announcement-batch.v1",
            "provider": QMT_EVENT_SOURCE,
            "period": "announcement",
            "catalog_batch_id": "cat-20261229",
            "catalog_member_count": 1,
            "fact_cutoff_at": cutoff.isoformat(timespec="microseconds"),
            "received_at": known.isoformat(timespec="microseconds"),
            "decision_at": known.isoformat(timespec="microseconds"),
            "query_end_time": cutoff.strftime("%Y%m%d%H%M%S"),
            "source_response_hash": empty_resp_hash,
            "global_batch_root_hash": canonical_hash({"batch": batch_tag}),
            "catalog_manifest_hash": canonical_hash({"manifest": "m1"}),
            "catalog_member_set_hash": canonical_hash({"members": ["002507"]}),
        }

    t1_cut = datetime(2026, 12, 29, 20, 58, 49)
    t1_known = datetime(2026, 12, 29, 22, 4, 51)
    r1 = append_source_coverage(
        eng,
        fact_kind="event",
        stock_code="002507",
        window_start="2026-11-29",
        window_end="2026-12-29",
        known_at=t1_known,
        received_at=t1_known,
        covered_through_at=t1_cut,
        watermark_kind="QUERY_CUTOFF",
        watermark_evidence=_ev(t1_cut, t1_known, "b1"),
        source_rows=[],
        fact_bindings=[],
        source=QMT_EVENT_SOURCE,
        batch_id="qmt-ann-20261229T205849-test",
    )
    assert r1.idempotent is False
    # Interleaved later writer appends rev 2 with newer known_at
    t2_cut = datetime(2026, 12, 29, 22, 18, 54)
    t2_known = datetime(2026, 12, 29, 22, 18, 56)
    r2 = append_source_coverage(
        eng,
        fact_kind="event",
        stock_code="002507",
        window_start="2026-12-26",
        window_end="2026-12-29",
        known_at=t2_known,
        received_at=t2_known,
        covered_through_at=t2_cut,
        watermark_kind="QUERY_CUTOFF",
        watermark_evidence=_ev(t2_cut, t2_known, "exposure1"),
        source_rows=[],
        fact_bindings=[],
        source=QMT_EVENT_SOURCE,
        batch_id="exposure-risk-test1",
    )
    assert r2.revision_no == 2
    # Replay of b1 must recognize existing committed row without inserting rev 3
    r1_again = append_source_coverage(
        eng,
        fact_kind="event",
        stock_code="002507",
        window_start="2026-11-29",
        window_end="2026-12-29",
        known_at=t1_known,
        received_at=t1_known,
        covered_through_at=t1_cut,
        watermark_kind="QUERY_CUTOFF",
        watermark_evidence=_ev(t1_cut, t1_known, "b1"),
        source_rows=[],
        fact_bindings=[],
        source=QMT_EVENT_SOURCE,
        batch_id="qmt-ann-20261229T205849-test",
    )
    assert r1_again.idempotent is True
    assert r1_again.coverage_id == r1.coverage_id
    with eng.connect() as conn:
        cnt = conn.execute(text("SELECT COUNT(*) FROM st_pit_source_coverage WHERE stock_code='002507'")).scalar()
    assert cnt == 2
    rb = load_event_facts(
        eng,
        codes=["002507"],
        decision_at=datetime(2026, 12, 29, 22, 20, 0),
        fact_cutoff_at=datetime(2026, 12, 29, 22, 18, 54),
        start_date="2026-12-26",
        end_date="2026-12-29",
        require_qmt_complete_batch=False,
    )
    assert rb.status_for("002507") == PIT_AVAILABLE


def test_v4_release_evidence_rejects_intraday_manual_run_before_ready_cutoff():
    """v4 #14 & #16: target_trade_date fallback rejects pre-cutoff runs; closeout tasks in NON_TRADING_DAY_SKIP_TYPES."""
    import hashlib
    import json
    from server.api import scheduler_runtime as sr

    assert "daily_data_closeout_verify" in sr.NON_TRADING_DAY_SKIP_TYPES
    assert "daily_data_closeout_repair" in sr.NON_TRADING_DAY_SKIP_TYPES

    sha = "a" * 40
    run_uid = "b" * 32
    replay = "{}"
    replay_sha = hashlib.sha256(replay.encode("utf-8")).hexdigest()

    def _make_row(started_at: str):
        core = {
            "schema": sr._HISTORY_EVIDENCE_SCHEMA,
            "run_uid": run_uid,
            "task_id": 115,
            "task_type": "target_turnover_snapshot",
            "status": "success",
            "exit_code": 0,
            "build_sha": sha,
            "validation_checked": True,
            "validation_ok": True,
            "target_trade_date": "2026-12-29",
            "started_at": started_at,
            "machine_output_sha256": replay_sha,
            "replay_output": replay,
            "replay_output_sha256": replay_sha,
        }
        ev = {**core, "evidence_sha256": hashlib.sha256(json.dumps(core, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()}
        return {
            "id": 115,
            "task_type": "target_turnover_snapshot",
            "_release_terminal_run_uid": run_uid,
            "_release_terminal_exit_code": 0,
            "_release_terminal_status": "success",
            "_release_terminal_build_sha": sha,
            "_release_terminal_output": json.dumps(ev, sort_keys=True),
            "_release_expected_target_required": True,
            "_release_expected_target_available": True,
            "_release_expected_target_date": "2026-12-29",
        }

    # 10:30 manual run precedes target_turnover_snapshot 15:50 ready cutoff -> rejected
    assert sr._release_history_evidence_valid(_make_row("2026-12-29 10:30:00"), sha) is False
    # 15:55 post-close run meets 15:50 ready cutoff -> accepted
    assert sr._release_history_evidence_valid(_make_row("2026-12-29 15:55:00"), sha) is True


def test_v4_arena_and_paper_ledger_reject_out_of_order_review():
    """v4 #12 & #17: out-of-order D-1 review never overwrites D curve in arena or unified paper ledger."""
    from sqlalchemy import text
    from server.engine import arena_evolution, solo_risk_guard
    from server.engine.gj_live_broker import _kv_get

    eng = _mem_db()
    with eng.begin() as conn:
        conn.execute(text(
            "INSERT INTO sm_stock_kline "
            "(stock_code, trade_date, k_type, adjust_type, open, high, low, close, volume, change_pct) VALUES "
            "('600152','2026-12-28',1,0,7.0,7.2,6.9,7.1,1000,1.4),"
            "('600152','2026-12-29',1,0,7.1,7.3,7.0,7.2,1000,1.4)"
        ))
    arena_evolution.sync_arena_challengers(eng, mode="review", trade_date="2026-12-29")
    arena_evolution.sync_arena_challengers(eng, mode="review", trade_date="2026-12-28")
    with eng.connect() as conn:
        doc = _kv_get(conn, arena_evolution.KEY_ARENA_LEDGER, {})
    for bk in doc["books"].values():
        assert bk["last_review_date"] == "2026-12-29"
        assert [e["trade_date"] for e in bk["equity_curve"]] == ["2026-12-29"]

    truth_d = {"trade_date": "2026-12-29", "no_trade_gate": {"no_trade": True}, "metrics": {"return_median_pct": 0.0}}
    truth_prev = {"trade_date": "2026-12-28", "no_trade_gate": {"no_trade": True}, "metrics": {"return_median_pct": -1.0}}
    caps = {"effective_position_cap_pct": 0, "effective_single_cap_pct": 0}
    solo_risk_guard.sync_unified_paper_ledger(eng, market_truth=truth_d, action_pool={"trade_date": "2026-12-29", "flat_items": []}, effective_caps=caps, mode="review")
    solo_risk_guard.sync_unified_paper_ledger(eng, market_truth=truth_prev, action_pool={"trade_date": "2026-12-28", "flat_items": []}, effective_caps=caps, mode="review")
    with eng.connect() as conn:
        st = _kv_get(conn, solo_risk_guard.KEY_UNIFIED_PAPER_LEDGER, {})
    assert st["last_review_date"] == "2026-12-29"
    assert [e["trade_date"] for e in st["equity_curve"]] == ["2026-12-29"]


def test_v4_p0_1_2_3_and_p1_11_wecom_idem_cockpit_and_minute_open_fallback():
    """v4 #1/#2/#3/#11: WeCom idem_key matches content_sha256; cockpit reads market_open_up_pct & clears D-1 open; post-09:30 minute fallback."""
    from datetime import datetime
    from pathlib import Path
    from sqlalchemy import text
    from integrations.wecom import delivery as wecom_del
    from server.engine import solo_cockpit, strategy_four_lanes

    repo_root = Path(__file__).resolve().parents[1]
    # 1. Verify battle_chain_delivery no longer passes static truth_hash as idem_key
    src = (repo_root / "server" / "common" / "battle_chain_delivery.py").read_text(encoding="utf-8")
    assert "battle-chain:{window}:{truth['trade_date']}:{rendered['content_sha256']}" in src
    assert "battle-chain:intraday:{slot}:{rendered['content_sha256']}" in src

    # 2. Verify solo_cockpit uses pool['market_open_up_pct'] and resets D-1 snap_open
    cockpit_src = (repo_root / "server" / "engine" / "solo_cockpit.py").read_text(encoding="utf-8")
    assert 'pool.get("market_open_up_pct")' in cockpit_src
    assert 'base_sn["snap_open"] = None' in cockpit_src

    # 3. Post-09:30 confirm_auction_pool falls back to earliest sm_stock_minute open when snapshot is D-1
    from sqlalchemy import create_engine
    eng = create_engine("sqlite+pysqlite:///:memory:", future=True)
    with eng.begin() as conn:
        conn.execute(text(
            "CREATE TABLE sm_stock_snapshot (stock_code TEXT, open REAL, price REAL, pre_close REAL, change_pct REAL, trade_date TEXT)"
        ))
        conn.execute(text(
            "INSERT INTO sm_stock_snapshot (stock_code, open, price, pre_close, change_pct, trade_date) "
            "VALUES ('600152', 7.00, 7.10, 6.95, 2.15, '2026-12-29')"
        ))
        conn.execute(text(
            "CREATE TABLE sm_stock_minute (stock_code TEXT, trade_date TEXT, trade_time TEXT, open REAL)"
        ))
        conn.execute(text(
            "INSERT INTO sm_stock_minute VALUES "
            "('600152', '2026-12-30', '2026-12-30 09:31:00', 7.25),"
            "('600152', '2026-12-30', '2026-12-30 09:32:00', 7.40)"
        ))
    pool = {
        "trade_date": "2026-12-29",
        "execution_date": "2026-12-30",
        "flat_items": [{
            "stock_code": "600152",
            "stock_name": "维科技术",
            "close": 7.10,
            "strategy_key": "domestic_mainline",
            "verified_plan": {"strategy_key": "domestic_mainline", "requires_market_open_up_pct": 50.0},
        }],
    }
    import unittest.mock as mock
    with mock.patch.object(strategy_four_lanes, "_now_shanghai", return_value=datetime(2026, 12, 30, 9, 35, 0)):
        out = strategy_four_lanes.confirm_auction_pool(
            eng, pool, market_open_up_pct=62.0, persist=False
        )
    it = out["flat_items"][0]
    assert it["auction_open"] == 7.25
    assert it["auction_status"] == "EXECUTABLE"
    assert out["market_open_up_pct"] == 62.0
    assert wecom_del is not None


def test_v4_colocated_qmt_bootstrap_read_release_activation(monkeypatch):
    """Co-located Windows QMT strategy reload verifies active primary build when Linux trigger seal is absent."""
    import pytest
    from server.api import scheduler_runtime as sr
    from tools import run_qmt_windows_edge_release_bootstrap as boot

    sha = "a" * 40
    monkeypatch.setattr(
        boot,
        "check_qmt_edge_release_activation",
        lambda *_a, **_k: (_ for _ in ()).throw(boot.QmtEdgeReleaseReceiptError("release activation trigger seal is unavailable")),
    )

    class _DummyConn:
        def __enter__(self):
            return self
        def __exit__(self, *a):
            return False

    class _DummyEng:
        def connect(self):
            return _DummyConn()

    # Without explicit opt-in, must stay fail-closed
    monkeypatch.delenv("PROBIGA_CO_LOCATED_WINDOWS_QMT", raising=False)
    with pytest.raises(boot.QmtEdgeReleaseReceiptError):
        boot.read_release_activation(_DummyEng(), expected_build_sha=sha)

    # With explicit co-located opt-in and verified primary server, returns READY
    monkeypatch.setenv("PROBIGA_CO_LOCATED_WINDOWS_QMT", "1")
    monkeypatch.setattr(sr, "_co_located_windows_qmt_ready", lambda *_a, **_k: (True, "ready"))
    res = boot.read_release_activation(_DummyEng(), expected_build_sha=sha)
    assert res["status"] == "READY"
    assert res["activation_granted"] is True
    assert res["build_sha"] == sha
    assert res["database_writes"] is False


def test_v4_bigqmt_desktop_ram_reserve_caps_at_2gib_and_stays_read_only(monkeypatch):
    """BigQMT history guard caps default reserve at 2 GiB on 32 GiB desktops while blocking <2 GiB and keeping AST read-only."""
    import importlib.util
    from pathlib import Path
    import pytest
    from tools.run_big_qmt_bridge import validate_read_only_strategy_source

    bridge_path = Path(__file__).resolve().parents[1] / "integrations" / "bigqmt" / "qmt_strategy" / "probiga_big_qmt_bridge.py"
    validate_read_only_strategy_source(bridge_path.read_bytes())

    spec = importlib.util.spec_from_file_location("probiga_big_qmt_bridge_test", bridge_path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    gb = 1024 ** 3
    monkeypatch.delenv("PROBIGA_QMT_HISTORY_MIN_FREE_BYTES", raising=False)
    monkeypatch.setattr(mod, "_native_resource_snapshot", lambda: {
        "total_physical": 32 * gb,
        "available_physical": int(2.4 * gb),
        "available_commit": int(4.5 * gb),
        "private_bytes": int(1.6 * gb),
        "working_set_bytes": int(1.0 * gb),
        "handles": 5000,
    })
    mod._check_native_history_budget("get_market_data_ex_ori", "before")
    assert mod._native_resource_state["status"] == "READY"
    assert mod._native_resource_state["reserve_bytes"] == 2 * gb

    monkeypatch.setattr(mod, "_native_resource_snapshot", lambda: {
        "total_physical": 32 * gb,
        "available_physical": int(1.8 * gb),
        "available_commit": int(4.5 * gb),
        "private_bytes": int(1.6 * gb),
        "working_set_bytes": int(1.0 * gb),
        "handles": 5000,
    })
    with pytest.raises(mod._NativeHistoryResourceBlocked, match="AVAILABLE_PHYSICAL"):
        mod._check_native_history_budget("get_market_data_ex_ori", "before")






