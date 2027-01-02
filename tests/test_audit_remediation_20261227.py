# -*- coding: utf-8 -*-
"""Comprehensive regression tests for the 2026-12-27 whole-repo audit remediation."""
from __future__ import annotations

from tests.test_unified_paper_causality import freeze_paper, review, seed_paper_minutes

import pytest
from fastapi import FastAPI, Request
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, text

from biz.stock_market.sina_kline_fetch import _eval_factor_data
from server.api import admin_auth
from server.api.routers.hot_data import _validate_ai_screen_sql
from server.common.config import get_settings
from server.engine.gj_live_broker import (
    sign_bridge_payload,
    submit_semi_auto_order,
    update_live_broker_switch,
)
from server.engine.market_truth import (
    apply_effective_caps_to_execution_plan,
    build_candidate_window_labels,
    read_unified_db_version,
)
from server.engine.solo_risk_guard import evaluate_external_market_gate
from server.engine.strategy_four_lanes import (
    LANE_ORDER,
    confirm_auction_pool,
    verified_pool_item,
)
from server.engine.verified_strategy import SELECTION_RULE_VERSION, VERIFIED_STRATEGY_VERSION, build_operation_plan
from tools import gj_live_relay
from tools.scan_tracked_secrets import scan_text


def _mem_db():
    eng = create_engine("sqlite:///:memory:")
    with eng.begin() as conn:
        conn.execute(text("""
            CREATE TABLE sm_stock_current (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                stock_code VARCHAR(16), short_name VARCHAR(64),
                price REAL, `change` REAL, change_pct REAL,
                volume REAL, amount REAL,
                snapshot_at VARCHAR(32), etl_sync_at VARCHAR(32)
            )
        """))
        conn.execute(text("""
            CREATE TABLE sm_stock_kline (
                stock_code VARCHAR(16), trade_date VARCHAR(10),
                k_type INT DEFAULT 1, adjust_type INT DEFAULT 0,
                open REAL, high REAL, low REAL, close REAL,
                volume REAL, change_pct REAL, quality_status VARCHAR(32)
            )
        """))
        conn.execute(text("""
            CREATE TABLE si_trade_calendar (
                trade_date VARCHAR(10), trade_status INT
            )
        """))
        conn.execute(text("""
            CREATE TABLE si_notice_eastmoney (
                stock_code VARCHAR(16), title VARCHAR(256),
                notice_date VARCHAR(10), source_time VARCHAR(32),
                received_at VARCHAR(32), etl_sync_at VARCHAR(32)
            )
        """))
        conn.execute(text("""
            CREATE TABLE sm_stock_snapshot (
                stock_code VARCHAR(16), open REAL, price REAL, pre_close REAL,
                change_pct REAL, trade_date VARCHAR(10)
            )
        """))
        conn.execute(text("""
            CREATE TABLE st_external_market_context (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                snapshot_id VARCHAR(64), symbol VARCHAR(64), display_name VARCHAR(64),
                change_pct REAL, captured_at VARCHAR(32)
            )
        """))
        conn.execute(text("""
            CREATE TABLE st_strategy_center_config (
                strategy_key VARCHAR(128) PRIMARY KEY, enabled INT DEFAULT 0, base_weight REAL DEFAULT 0,
                config_json TEXT, version INT DEFAULT 1, updated_by VARCHAR(64), updated_at VARCHAR(32)
            )
        """))
        conn.execute(text("""
            CREATE TABLE st_user_portfolio (
                stock_code VARCHAR(16), shares INT, is_holding INT, etl_sync_at VARCHAR(32)
            )
        """))
    return eng


def test_confirm_auction_pool_reads_real_sm_stock_current_ddl_and_rejects_pre0925_and_stale():
    eng = _mem_db()
    with eng.begin() as conn:
        # Stale Friday snapshot shows mild +1.0% open (would falsely pass if read!)
        conn.execute(text("INSERT INTO sm_stock_snapshot VALUES ('600101', 10.10, 10.20, 10.00, 2.0, '2026-12-25')"))
        # Fresh Monday 09:25 live quote using REAL sm_stock_current DDL (NO open/pre_close/trade_date columns!)
        conn.execute(text(
            "INSERT INTO sm_stock_current (stock_code, short_name, price, `change`, change_pct, snapshot_at, etl_sync_at) "
            "VALUES ('600101', '测试A', 10.60, 0.60, 6.0, '2026-12-28 09:25:05', '2026-12-28 09:25:06')"
        ))
        # Pre-09:25 cancelable virtual auction price must be rejected (stay PENDING_AUCTION!)
        conn.execute(text(
            "INSERT INTO sm_stock_current (stock_code, short_name, price, `change`, change_pct, snapshot_at, etl_sync_at) "
            "VALUES ('600102', '测试B', 10.10, 0.10, 1.0, '2026-12-28 09:20:00', '2026-12-28 09:20:01')"
        ))
        conn.execute(text("INSERT INTO sm_stock_snapshot VALUES ('600102', 10.05, 10.10, 10.00, 1.0, '2026-12-25')"))
        # Valid >=09:25 quote inside [-3.5%, +4.0%) must pass as EXECUTABLE
        conn.execute(text(
            "INSERT INTO sm_stock_current (stock_code, short_name, price, `change`, change_pct, snapshot_at, etl_sync_at) "
            "VALUES ('600103', '测试C', 10.15, 0.15, 1.5, '2026-12-28 09:25:12', '2026-12-28 09:25:13')"
        ))

    vp1 = build_operation_plan({"strategy_key": "icepoint", "close": 10.0}, signal_date="2026-12-25", buy_date="2026-12-28", sell_date="2026-12-29", rank=1)
    vp2 = build_operation_plan({"strategy_key": "domestic_mainline", "close": 10.0}, signal_date="2026-12-25", buy_date="2026-12-28", sell_date="2026-12-29", rank=1)
    vp3 = build_operation_plan({"strategy_key": "icepoint", "close": 10.0}, signal_date="2026-12-25", buy_date="2026-12-28", sell_date="2026-12-29", rank=2)
    pol = {"action_level": "EXECUTABLE", "action_label": "可做", "position_cap_pct": 70, "single_stock_cap_pct": 17.5}
    it1 = verified_pool_item({"stock_code": "600101", "stock_name": "测试A", "close": 10.0}, vp1, pol)
    it2 = verified_pool_item({"stock_code": "600102", "stock_name": "测试B", "close": 10.0}, vp2, pol)
    it3 = verified_pool_item({"stock_code": "600103", "stock_name": "测试C", "close": 10.0}, vp3, pol)
    assert it1["lane"] == "short_term"
    assert it2["lane"] == "mainline"

    pool = {
        "trade_date": "2026-12-25",
        "execution_date": "2026-12-28",
        "verified_strategy_version": VERIFIED_STRATEGY_VERSION,
        "selection_rule_version": SELECTION_RULE_VERSION,
        "flat_items": [it1, it2, it3],
        "lanes": {"short_term": [it1, it3], "swing": [], "main_wave": [], "mainline": [it2]},
    }
    res = confirm_auction_pool(eng, pool, persist=False)
    by_code = {x["stock_code"]: x for x in res["flat_items"]}
    assert by_code["600101"]["auction_status"] == "INVALIDATED"
    assert by_code["600101"]["auction_open"] == 10.6
    assert by_code["600102"]["auction_status"] == "PENDING_AUCTION"
    assert by_code["600103"]["auction_status"] == "EXECUTABLE"
    assert by_code["600103"]["auction_open"] == 10.15


def test_verified_execution_plan_not_overwritten_and_resonance_badges_recognized():
    vp = build_operation_plan({"strategy_key": "icepoint", "close": 10.0}, signal_date="2026-12-25", buy_date="2026-12-28", sell_date="2026-12-29", rank=1)
    pol = {"action_level": "EXECUTABLE", "action_label": "可做", "position_cap_pct": 50, "single_stock_cap_pct": 12}
    it = verified_pool_item({"stock_code": "600101", "stock_name": "测试A", "close": 10.0}, vp, pol)
    synced = apply_effective_caps_to_execution_plan(
        it["execution_plan"],
        {"effective_position_cap_pct": 50, "effective_single_cap_pct": 12, "probe_tranche_pct": 6.0, "add_tranche_pct": 6.0},
    )
    assert synced["add_tranche_pct"] == 0.0
    assert "一次买足" in synced["add_tranche_rule"]

    lbl = build_candidate_window_labels(
        edition="premarket", stage="PRE_AUCTION_WATCH", lane="short_term",
        observed_at="2026-12-28 08:30:00", data_cutoff_at="2026-12-28 08:30:00",
        close_trade_date="2026-12-25", applicable_trade_date="2026-12-28",
        premarket_adjustment="ADDED_RESONANCE",
    )
    assert "盘前增补" in lbl["selected_window_label"]


def test_external_gate_cutoff_prevents_monday_truth_hash_drift_and_db_version_tracks_portfolio():
    eng = _mem_db()
    with eng.begin() as conn:
        conn.execute(text("INSERT INTO st_external_market_context (snapshot_id, symbol, display_name, change_pct, captured_at) VALUES ('s_fri', 'nasdaq', '纳指', 0.5, '2026-12-25 08:15:00')"))
        conn.execute(text("INSERT INTO st_external_market_context (snapshot_id, symbol, display_name, change_pct, captured_at) VALUES ('s_mon', 'nasdaq', '纳指', -3.5, '2026-12-28 08:15:00')"))
        conn.execute(text("INSERT INTO st_user_portfolio VALUES ('600152', 3000, 1, '2026-12-25 18:00:00')"))
    with eng.connect() as conn:
        fri_gate = evaluate_external_market_gate(conn, as_of_cutoff="2026-12-25 23:59:59")
        mon_gate = evaluate_external_market_gate(conn, as_of_cutoff="2026-12-28 23:59:59")
    assert fri_gate["anti_nuclear"] is False
    assert mon_gate["anti_nuclear"] is True

    v1 = read_unified_db_version(eng)
    with eng.begin() as conn:
        conn.execute(text("UPDATE st_user_portfolio SET shares = 0, is_holding = 0, etl_sync_at = '2026-12-28 09:35:00' WHERE stock_code = '600152'"))
    v2 = read_unified_db_version(eng)
    assert v1 != v2


def test_security_auth_fail_closed_health_subroutes_logout_revocation_and_rate_limit(monkeypatch):
    monkeypatch.setenv("PROBIGA_DEPLOYMENT_MODE", "production")
    monkeypatch.setenv("PROBIGA_ADMIN_AUTH_ENABLED", "false")
    monkeypatch.setenv("PROBIGA_ADMIN_TOKEN", "")
    get_settings.cache_clear()
    try:
        assert admin_auth.admin_auth_status()["ready"] is False
        assert admin_auth.is_admin_protected_path("/api/health", "GET") is False
        assert admin_auth.is_admin_protected_path("/api/health/runtime", "GET") is True
        assert admin_auth.is_admin_protected_path("/market-pulse", "GET") is True

        # Session cookie revocation on logout (and anonymous logout cannot revoke active session)
        from server.api.routers.auth import router as auth_router
        cookie, _ = admin_auth.issue_operator_session_cookie_value("tok-abc")
        assert admin_auth.verify_operator_session_cookie(cookie, "tok-abc") is True
        admin_auth.revoke_all_operator_sessions()
        assert admin_auth.verify_operator_session_cookie(cookie, "tok-abc") is False

        # Header token brute-force triggers 429 lockout
        admin_auth.reset_token_rate_limiter()
        monkeypatch.setenv("PROBIGA_ADMIN_AUTH_ENABLED", "true")
        monkeypatch.setenv("PROBIGA_ADMIN_TOKEN", "real-secret-token")
        get_settings.cache_clear()
        app = FastAPI()
        app.include_router(auth_router, prefix="/api")

        @app.middleware("http")
        async def _mw(request: Request, call_next):
            blocked = admin_auth.validate_admin_request(request)
            return blocked if blocked is not None else await call_next(request)

        @app.get("/api/ping")
        def _ping():
            return {"ok": True}

        client = TestClient(app)
        live_cookie, _ = admin_auth.issue_operator_session_cookie_value("real-secret-token")
        # Unauthenticated logout must NOT revoke operator's valid session
        assert client.post("/api/auth/logout").status_code == 200
        assert admin_auth.verify_operator_session_cookie(live_cookie, "real-secret-token") is True
        # Authenticated logout MUST revoke operator's session immediately
        assert client.post("/api/auth/logout", cookies={admin_auth.ADMIN_SESSION_COOKIE: live_cookie}).status_code == 200
        assert admin_auth.verify_operator_session_cookie(live_cookie, "real-secret-token") is False

        codes = [client.get("/api/ping", headers={"X-ProBigA-Admin-Token": "bad"}).status_code for _ in range(7)]
        assert 429 in codes
    finally:
        admin_auth.reset_token_rate_limiter()
        get_settings.cache_clear()


def test_rce_sqli_broker_hardening_and_secrets_scanner(monkeypatch):
    # 1. Sina parser works without eval and rejects code execution payloads
    parsed = _eval_factor_data('var hfq=({"data":{"2026-12-25":"1.25"}});')
    assert parsed["data"]["2026-12-25"] == "1.25"
    with pytest.raises(Exception):
        _eval_factor_data("var x=(__import__('os').system('echo pwned'));")

    # 2. AI screen SQL validator blocks comma-joins, STRAIGHT_JOIN, LOAD_FILE
    with pytest.raises(ValueError):
        _validate_ai_screen_sql("SELECT config_json FROM sm_stock_kline, st_strategy_center_config")
    with pytest.raises(ValueError):
        _validate_ai_screen_sql("SELECT * FROM sm_stock_kline STRAIGHT_JOIN st_strategy_center_config ON 1=1")
    with pytest.raises(ValueError):
        _validate_ai_screen_sql("SELECT LOAD_FILE('/etc/passwd') FROM sm_stock_kline")
    assert "LIMIT" in _validate_ai_screen_sql("SELECT stock_code, close FROM sm_stock_kline WHERE trade_date='2026-12-25'")

    # 3. Live broker fail-closed kill switch, LATEST block, FULL_AUTO block, HMAC signing
    eng = _mem_db()
    monkeypatch.delenv("PROBIGA_LIVE_BROKER_ENABLED", raising=False)
    sw = update_live_broker_switch(eng, enabled=True)
    assert sw["status"] == "blocked"
    ord_block = submit_semi_auto_order(eng, stock_code="600152", stock_name="维科", side="BUY", quantity=100, limit_price=7.0)
    assert ord_block["accepted"] is False
    monkeypatch.setenv("PROBIGA_LIVE_BROKER_ENABLED", "1")
    ord_latest = submit_semi_auto_order(eng, stock_code="600152", stock_name="维科", side="BUY", quantity=100000, limit_price=0.01, price_type="LATEST")
    assert ord_latest["accepted"] is False and "LIMIT" in ord_latest["message"]

    sig = sign_bridge_payload({"ok": True, "queued_orders": []}, "bridge-secret")
    assert len(sig) == 64

    # 4. Relay refuses plaintext non-loopback HTTP
    gj_live_relay._assert_safe_api_base("http://127.0.0.1:18000")
    gj_live_relay._assert_safe_api_base("https://example.com")
    with pytest.raises(RuntimeError):
        gj_live_relay._assert_safe_api_base("http://47.113.123.190")

    # 5. Secrets scanner catches hardcoded brokerage account IDs and WeCom webhook keys
    sample_acc = "ACCOUNT" + '_ID = "1234567890"'
    sample_wecom = 'URL = "https://qyapi.weixin.qq.com/cgi-bin/webhook/' + 'send?key=12345678-1234-1234-1234-1234567890ab"'
    assert any(f.kind == "BROKER_ACCOUNT_LITERAL" for f in scan_text("tools/foo.py", sample_acc))
    assert any(f.kind == "WECOM_WEBHOOK_KEY" for f in scan_text("tools/foo.py", sample_wecom))

    # 6. Manual scheduler launch enforces MANUAL_SCHEDULER_RUN_FORBIDDEN_TASK_TYPES (blocks datasource bypass)
    from server.api.scheduler_runtime import launch_scheduler_task
    from server.common.release_data_readiness_contract import MANUAL_SCHEDULER_RUN_FORBIDDEN_TASK_TYPES
    forbidden_type = next(iter(MANUAL_SCHEDULER_RUN_FORBIDDEN_TASK_TYPES))
    res_m = launch_scheduler_task({"id": 999, "task_name": "heavy", "task_type": forbidden_type, "enabled": 1}, engine=eng, trigger_source="manual")
    assert res_m["accepted"] is False and res_m["status"] == "manual_run_forbidden"


def test_reaudit_fixes_notices_dual_wallet_suspension_auth_broker_calendar_and_quotes(monkeypatch):
    # 1. 08:30 critical notice veto catches dict return from classify_notice_title (被立案/终止上市/重大违法)
    from biz.analysis.premarket_recommend_refresh import _pre_cutoff_critical_notices
    eng = _mem_db()
    with eng.begin() as conn:
        conn.execute(text(
            "INSERT INTO si_notice_eastmoney VALUES ('600501', '关于收到证监会立案告知书暨被立案的公告', '2026-12-28', '2026-12-28 07:30:00', '2026-12-28 07:31:00', '2026-12-28 07:31:00')"
        ))
        conn.execute(text(
            "INSERT INTO si_notice_eastmoney VALUES ('600502', '公司股票可能被终止上市的风险提示公告', '2026-12-28', '2026-12-28 08:05:00', '2026-12-28 08:06:00', '2026-12-28 08:06:00')"
        ))
    crit = _pre_cutoff_critical_notices(eng, ["600501", "600502"], prev_td="2026-12-25", cutoff_str="2026-12-28 08:30:00")
    assert "600501" in crit and "600502" in crit

    # 2. Plan B unified main wallet (100%/2 slots on 50k) + icepoint override of legacy market_truth.no_trade + suspended/limit-down exit deferral
    from server.engine.solo_risk_guard import sync_unified_paper_ledger
    vp_m = build_operation_plan({"strategy_key": "icepoint", "close": 10.0}, signal_date="2026-12-25", buy_date="2026-12-28", sell_date="2026-12-29", rank=1)
    vp_ml = build_operation_plan({"strategy_key": "domestic_mainline", "close": 10.0}, signal_date="2026-12-28", buy_date="2026-12-29", sell_date="2026-12-30", rank=1)
    pol_m = {"action_level": "EXECUTABLE", "action_label": "冰点承接", "position_cap_pct": 100, "single_stock_cap_pct": 50.0}
    # Day 1: Legacy market_truth says no_trade=True, but verified icepoint decision says TRADE -> MUST BUY!
    main_items = []
    for idx, sc in enumerate(("600201",), start=1):
        it = verified_pool_item({"stock_code": sc, "stock_name": f"冰点{idx}", "industry": f"行业{idx}", "close": 10.0}, vp_m, pol_m)
        it["auction_status"] = "EXECUTABLE"
        it["auction_open"] = 10.0
        main_items.append(it)
    st1 = freeze_paper(
        eng,
        market_truth={"trade_date": "2026-12-25", "no_trade_gate": {"no_trade": True, "light": "RED"}, "metrics": {"return_median_pct": -3.8}},
        action_pool={"trade_date": "2026-12-25", "execution_date": "2026-12-28", "verified_strategy_version": VERIFIED_STRATEGY_VERSION, "decision": {"status": "TRADE", "light": "GREEN"}, "flat_items": main_items},
        effective_caps={"effective_position_cap_pct": 100, "effective_single_cap_pct": 50.0, "binding_source": "action_policy"},
        mode="auction",
    )
    assert not st1["open_positions"] and len(st1["pending_orders"]) == 1
    assert st1["last_review_date"] == ""  # 09:26 auction must NOT mark 18:15 review green!

    with eng.begin() as conn:
        conn.execute(text("INSERT INTO sm_stock_kline VALUES ('600201', '2026-12-29', 1, 0, 0, 0, 0, 10.0, 0, 0.0, 'SUSPENDED')"))
        conn.execute(text("INSERT INTO sm_stock_kline VALUES ('600301', '2026-12-29', 1, 0, 10.0, 10.2, 9.95, 10.1, 50000, 1.0, 'VALIDATED')"))
        conn.execute(text("INSERT INTO sm_stock_kline VALUES ('600201', '2026-12-30', 1, 0, 0, 0, 0, 10.0, 0, 0.0, 'SUSPENDED')"))
        conn.execute(text("INSERT INTO sm_stock_kline VALUES ('600301', '2026-12-30', 1, 0, 9.8, 9.9, 9.40, 9.45, 80000, -6.4, 'VALIDATED')"))
    seed_paper_minutes(eng, {
        ("600201", "2026-12-28"): (10, [10]),
        ("600301", "2026-12-29"): (10, [10, 10.1]),
        ("600301", "2026-12-30"): (10.1, [9.4, 9.45]),
    })
    assert review(eng, "2026-12-28")["open_positions_count"] == 1

    # Day 2: Main wallet holds 1 slot (50%); 2nd slot takes confirmed domestic_mainline pick cleanly (max 2 slots total)
    pol_ml = {"action_level": "EXECUTABLE", "action_label": "国内主线", "position_cap_pct": 100, "single_stock_cap_pct": 50.0}
    ml_item = verified_pool_item({"stock_code": "600301", "stock_name": "主线1", "industry": "行业9", "close": 10.0}, vp_ml, pol_ml)
    ml_item["auction_status"] = "EXECUTABLE"
    ml_item["auction_open"] = 10.0
    st2 = freeze_paper(
        eng,
        market_truth={"trade_date": "2026-12-28", "no_trade_gate": {"no_trade": False}, "metrics": {}},
        action_pool={"trade_date": "2026-12-28", "execution_date": "2026-12-29", "verified_strategy_version": VERIFIED_STRATEGY_VERSION, "decision": {"status": "TRADE", "light": "GREEN"}, "flat_items": [ml_item]},
        effective_caps={"effective_position_cap_pct": 100, "effective_single_cap_pct": 50.0, "binding_source": "action_policy"},
        mode="auction",
    )
    assert len(st2["open_positions"]) == 1 and len(st2["pending_orders"]) == 1
    assert any(p["stock_code"] == "600301" and p["wallet"] == "main" for p in st2["pending_orders"])

    # Day 2/3 review: 600201 suspended (vol=0, MUST stay open), 600301 hits -5% HARD_STOP on Day 3 -> ONLY 600301 sells!
    sync_unified_paper_ledger(
        eng,
        market_truth={"trade_date": "2026-12-29", "no_trade_gate": {"no_trade": False}, "metrics": {}},
        action_pool={"trade_date": "2026-12-29", "verified_strategy_version": VERIFIED_STRATEGY_VERSION, "decision": {"status": "CASH"}, "flat_items": []},
        effective_caps={"effective_position_cap_pct": 0, "effective_single_cap_pct": 0, "binding_source": "action_policy"},
        mode="review",
    )
    st3 = sync_unified_paper_ledger(
        eng,
        market_truth={"trade_date": "2026-12-30", "no_trade_gate": {"no_trade": False}, "metrics": {}},
        action_pool={"trade_date": "2026-12-30", "verified_strategy_version": VERIFIED_STRATEGY_VERSION, "decision": {"status": "CASH"}, "flat_items": []},
        effective_caps={"effective_position_cap_pct": 0, "effective_single_cap_pct": 0, "binding_source": "action_policy"},
        mode="review",
    )
    still_open = {p["stock_code"] for p in st3["open_positions"]}
    assert "600201" in still_open and "600301" not in still_open

    # Also verify one-word limit-down lock prevents forced sale in separate slot
    eng_dt = _mem_db()
    it_dt = verified_pool_item({"stock_code": "600202", "stock_name": "跌停锁定", "industry": "行业2", "close": 10.0}, vp_m, pol_m)
    it_dt["auction_status"] = "EXECUTABLE"
    it_dt["auction_open"] = 10.0
    freeze_paper(
        eng_dt,
        market_truth={"trade_date": "2026-12-25", "no_trade_gate": {"no_trade": False}, "metrics": {}},
        action_pool={"trade_date": "2026-12-25", "execution_date": "2026-12-28", "verified_strategy_version": VERIFIED_STRATEGY_VERSION, "decision": {"status": "TRADE", "light": "GREEN"}, "flat_items": [it_dt]},
        effective_caps={"effective_position_cap_pct": 100, "effective_single_cap_pct": 50.0, "binding_source": "action_policy"},
        mode="auction",
    )
    with eng_dt.begin() as conn:
        conn.execute(text("INSERT INTO sm_stock_kline VALUES ('600202', '2026-12-29', 1, 0, 9.0, 9.0, 9.0, 9.0, 1000, -10.0, 'VALIDATED')"))
    seed_paper_minutes(eng_dt, {
        ("600202", "2026-12-28"): (10, [10]), ("600202", "2026-12-29"): (10, [9]),
    })
    review(eng_dt, "2026-12-28")
    st_dt = sync_unified_paper_ledger(
        eng_dt,
        market_truth={"trade_date": "2026-12-29", "no_trade_gate": {"no_trade": False}, "metrics": {}},
        action_pool={"trade_date": "2026-12-29", "verified_strategy_version": VERIFIED_STRATEGY_VERSION, "decision": {"status": "CASH"}, "flat_items": []},
        effective_caps={"effective_position_cap_pct": 0, "effective_single_cap_pct": 0, "binding_source": "action_policy"},
        mode="review",
    )
    assert {p["stock_code"] for p in st_dt["open_positions"]} == {"600202"}
    assert st3["last_review_date"] == "2026-12-30"

    # 3. load_action_pool(..., edition='premarket') fails closed when premarket edition is absent
    from server.engine.strategy_four_lanes import ACTION_POOL_KEY, load_action_pool
    from server.engine.gj_live_broker import _kv_set, confirm_live_trigger, sync_from_bigqmt_bridge, KEY_ORDERS, KEY_TRIGGERS
    with eng.begin() as conn:
        _kv_set(conn, ACTION_POOL_KEY, {"by_date": {"2026-12-25": {"status": "READY", "trade_date": "2026-12-25", "editions": {"post_close": {"status": "READY", "trade_date": "2026-12-25"}}}}}, updated_by="test")
    pm_miss = load_action_pool(eng, trade_date="2026-12-25", edition="premarket")
    assert pm_miss["status"] == "UNAVAILABLE"

    # 4. Static HTML trailing-slash / NTFS ADS bypass blocked + old v1 cookie rejected
    assert admin_auth.is_admin_protected_path("/static/index.html/", "GET") is True
    assert admin_auth.is_admin_protected_path("/static/index.html::$DATA", "GET") is True
    assert admin_auth.verify_operator_session_cookie("v1.9999999999.abc." + "0" * 64, "secret-tok") is False

    # 5. Live broker order expiry & stale trigger rejection
    with eng.begin() as conn:
        _kv_set(conn, KEY_ORDERS, [{"order_uid": "ord-old-1", "status": "QUEUED", "created_at": "2026-12-28 09:26:00", "expires_at": "2026-12-28 09:29:00"}], updated_by="test")
        _kv_set(conn, KEY_TRIGGERS, [{"trigger_uid": "trig-old-1", "status": "PENDING_CONFIRM", "stock_code": "600152", "side": "SELL", "suggested_qty": 100, "suggested_price": 7.0, "created_at": "2020-01-01 09:30:00"}], updated_by="test")
    sync_res = sync_from_bigqmt_bridge(eng, account_mask="test", total_asset=100000, cash=100000, market_value=0, frozen_cash=0, positions=[])
    assert sync_res["queued_orders"] == []
    trig_res = confirm_live_trigger(eng, "trig-old-1")
    assert trig_res["accepted"] is False and "10分钟" in trig_res["message"]

    # 6. Authoritative holiday calendar fail-closed + BSE 92xxxx quote scaling & no fillna(0)
    from server.common.authoritative_market_clock import is_trade_day
    with eng.begin() as conn:
        conn.execute(text("INSERT INTO si_trade_calendar VALUES ('2026-10-01', 0), ('2026-12-28', 1)"))
    assert is_trade_day(eng, "2026-10-01") is False  # National Day Thursday
    assert is_trade_day(eng, "2026-12-28") is True
    assert is_trade_day(eng, "2099-01-05") is False  # Missing row fails closed

    from biz.stock_market import realtime_quotes
    import pandas as pd

    class _FakeRes:
        status_code = 200
        text = 'var hq_str_s_bj920021="流金科技,7.02,-0.43,-5.77,100,50";\nvar hq_str_s_sh600152="维科技术,6.43,0.19,3.04,bad,bad";'

    monkeypatch.setattr(realtime_quotes.requests, "get", lambda *a, **kw: _FakeRes())
    df_q = realtime_quotes.fetch_list_market_current(["920021", "600152"])
    row_bj = df_q[df_q["stock_code"] == "920021"].iloc[0]
    row_sh = df_q[df_q["stock_code"] == "600152"].iloc[0]
    assert float(row_bj["volume"]) == 100.0 and float(row_bj["amount"]) == 50.0
    assert pd.isna(row_sh["volume"]) and pd.isna(row_sh["amount"])

    # 7. qmt-ingest deep JSON nesting raises QmtLinuxIngestProtocolError (not unhandled RecursionError)
    from server.common.qmt_linux_ingest_protocol import QmtLinuxIngestProtocolError, decode_object
    deep_json = (b"[" * 1500) + (b"]" * 1500)
    with pytest.raises(QmtLinuxIngestProtocolError):
        decode_object(deep_json, limit=len(deep_json) + 10)
