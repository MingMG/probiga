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
