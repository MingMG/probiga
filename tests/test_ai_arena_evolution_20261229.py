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

    # 1. Auction entry opens Challenger A (fast T+2, MAX_PER_INDUSTRY=2 caps 3rd 计算机 stock)
    #    + Challenger C (steady defense: rejects missing vol20 and high vol20=5.2, accepts only vol20=2.5!)
    pool_auc = {
        "flat_items": [
            {"stock_code": "600100", "stock_name": "算力0", "industry": "计算机", "auction_status": "EXECUTABLE", "auction_open": 10.0, "vol20": 2.5},
            {"stock_code": "600102", "stock_name": "算力2高波", "industry": "计算机", "auction_status": "EXECUTABLE", "auction_open": 10.0, "vol20": 5.2},
            {"stock_code": "600103", "stock_name": "算力3缺波动", "industry": "计算机", "auction_status": "EXECUTABLE", "auction_open": 10.0},
        ]
    }
    arena_evolution.sync_arena_challengers(
        eng,
        mode="auction",
        trade_date="2026-12-28",
        execution_date="2026-12-28",
        action_pool=pool_auc,
        market_truth={"market_trend_20d": {"above_ma20": True}},
    )

    # 2a. After-hours (18:08) intraday pulse MUST BE BLOCKED (zero look-ahead after 14:45!)
    from datetime import datetime as _dt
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

    # 3. Day 2 review (2026-12-29): Challenger A exited 2 stocks capped by MAX_PER_INDUSTRY=2; Challenger C held ONLY 600100 (vol20=2.5)!
    lb = arena_evolution.sync_arena_challengers(eng, mode="review", trade_date="2026-12-29")
    by_k = {r["key"]: r for r in lb["rows"]}
    assert by_k["challenger_fast_t2"]["closed_count"] == 2
    assert by_k["challenger_fast_t2"]["recent_closed"][0]["exit_reason"] == "T2_FAST_EXIT"
    assert by_k["challenger_steady_defense"]["open_count"] == 1
    assert by_k["challenger_steady_defense"]["open_positions"][0]["stock_code"] == "600100"
    assert by_k["challenger_intraday_rev"]["open_count"] == 1

    # 4. Day 3 (2026-12-30): 600100 rallies to 11.30 (+7.6% after Challenger A's exit at 10.50) -> sold_too_early detects it!
    monkeypatch.setattr(
        ai_copilot,
        "generate_local_llm_text",
        lambda prompt, **kw: ("【今日打脸复盘】检测踏空与卖飞。\n【暗病与数据体检】111号任务失败。\n【擂台对比观察】挑战者B捕捉盘中反转。\n【下一轮进化动作】继续跟踪。", "antigravity", "Gemini Hydrogen (Low)"),
    )
    sr = arena_evolution.run_daily_self_review(eng, trade_date="2026-12-30", allow_llm=True, force=True)
    assert sr["ai_source"] == "antigravity"
    assert any(x["stock_code"] == "600100" and x["missed_gain_pct"] >= 6.0 for x in sr["sold_too_early"])

    sr29 = arena_evolution.run_daily_self_review(eng, trade_date="2026-12-29", allow_llm=True, force=True)
    assert sr29["missed_opportunities"]  # Caught 12-28 empty -> 12-29 +5% rally!
    assert any("111" in d["area"] for d in sr29["health_defects"])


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
