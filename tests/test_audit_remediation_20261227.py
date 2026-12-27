# -*- coding: utf-8 -*-
"""Comprehensive regression tests for the 2026-12-27 whole-repo audit remediation."""
from __future__ import annotations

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
from server.engine.verified_strategy import VERIFIED_STRATEGY_VERSION, build_operation_plan
from tools import gj_live_relay
from tools.scan_tracked_secrets import scan_text


def _mem_db():
    eng = create_engine("sqlite:///:memory:")
    with eng.begin() as conn:
        conn.execute(text("""
            CREATE TABLE sm_stock_current (
                stock_code VARCHAR(16), open REAL, price REAL, pre_close REAL,
                change_pct REAL, trade_date VARCHAR(10), etl_sync_at VARCHAR(32)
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


def test_confirm_auction_pool_reads_fresh_sm_stock_current_and_rejects_stale_snapshot():
    eng = _mem_db()
    with eng.begin() as conn:
        # Stale Friday snapshot shows mild +1.0% open (would falsely pass if read!)
        conn.execute(text("INSERT INTO sm_stock_snapshot VALUES ('600101', 10.10, 10.20, 10.00, 2.0, '2026-12-25')"))
        # Fresh Monday 09:25 live quote in sm_stock_current gaps +6.0% (must INVALIDATE!)
        conn.execute(text("INSERT INTO sm_stock_current VALUES ('600101', 10.60, 10.60, 10.00, 6.0, '2026-12-28', '2026-12-28 09:25:05')"))
        # Second stock has ONLY stale Friday snapshot, no Monday quote (must stay PENDING_AUCTION!)
        conn.execute(text("INSERT INTO sm_stock_snapshot VALUES ('600102', 10.05, 10.10, 10.00, 1.0, '2026-12-25')"))

    vp1 = build_operation_plan({"strategy_key": "icepoint", "close": 10.0}, signal_date="2026-12-25", buy_date="2026-12-28", sell_date="2026-12-29", rank=1)
    vp2 = build_operation_plan({"strategy_key": "routine", "close": 10.0}, signal_date="2026-12-25", buy_date="2026-12-28", sell_date="2026-12-29", rank=1)
    pol = {"action_level": "EXECUTABLE", "action_label": "可做", "position_cap_pct": 70, "single_stock_cap_pct": 12}
    it1 = verified_pool_item({"stock_code": "600101", "stock_name": "测试A", "close": 10.0}, vp1, pol)
    it2 = verified_pool_item({"stock_code": "600102", "stock_name": "测试B", "close": 10.0}, vp2, pol)
    assert it1["lane"] == "short_term"
    assert it2["lane"] == "swing"

    pool = {
        "trade_date": "2026-12-25",
        "execution_date": "2026-12-28",
        "verified_strategy_version": VERIFIED_STRATEGY_VERSION,
        "flat_items": [it1, it2],
        "lanes": {"short_term": [it1], "swing": [it2], "main_wave": [], "mainline": []},
    }
    res = confirm_auction_pool(eng, pool, persist=False)
    by_code = {x["stock_code"]: x for x in res["flat_items"]}
    assert by_code["600101"]["auction_status"] == "INVALIDATED"
    assert by_code["600101"]["auction_open"] == 10.6
    assert by_code["600102"]["auction_status"] == "PENDING_AUCTION"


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
