"""Deterministic regression & contract tests for the 2026-12-03 holistic audit remediation."""
from __future__ import annotations

import ast
import io
import re
import zipfile
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import BaseModel
from sqlalchemy import create_engine, text

from server.api import admin_auth
from server.api.routers import auth as auth_router_mod
from server.api.routers import broad_etf_flow, health, hot_data, qmt_ingest, scheduler
from server.briefing_tools import router as briefing_router_mod
from server.common.qmt_linux_ingest_protocol import QmtLinuxIngestProtocolError
from server.engine import manifest_signal_math, sim_trade_engine
from server.trading_v2 import (
    accounting_evidence,
    ledger,
    matcher,
    multi_strategy_router,
    planner,
    reconciliation,
)
from server.trading_v2.domain import (
    AccountSnapshot,
    OrderSide,
    PositionState,
    Quote,
)
from server.trading_v3 import position_sync


ROOT = Path(__file__).resolve().parents[1]


class _UnrelatedInternalSecretModel(BaseModel):
    secret_field: str


# ---------------------------------------------------------------------------
# 1. Admin Auth Session Cookie & Browser Redirect Contract
# ---------------------------------------------------------------------------

def test_operator_cookie_login_status_refresh_logout_and_browser_redirect(monkeypatch):
    monkeypatch.setenv("PROBIGA_ADMIN_AUTH_ENABLED", "true")
    monkeypatch.setenv("PROBIGA_ADMIN_TOKEN", "audit-secret-token-2026")
    app = FastAPI()
    app.include_router(auth_router_mod.router, prefix="/api")

    @app.get("/")
    async def root_page():
        return {"page": "home"}

    @app.get("/api/protected/ping")
    async def protected_ping():
        return {"ok": True}

    @app.middleware("http")
    async def guard(request, call_next):
        denied = admin_auth.validate_admin_request(request)
        if denied is not None:
            return denied
        return await call_next(request)

    client = TestClient(app)

    # Unauthenticated HTML browser GET redirects to /login?next=...
    html_resp = client.get("/", headers={"Accept": "text/html"}, follow_redirects=False)
    assert html_resp.status_code == 302
    assert html_resp.headers["location"].startswith("/login?next=")

    # Unauthenticated API GET returns 401 with operator auth hint header
    api_resp = client.get("/api/protected/ping")
    assert api_resp.status_code == 401
    assert api_resp.headers.get(admin_auth.ADMIN_AUTH_REQUIRED_HEADER) == "required"

    # /api/auth/status accurately reflects unauthenticated state
    st0 = client.get("/api/auth/status").json()
    assert st0["enabled"] is True
    assert st0["authenticated"] is False

    # Wrong token is rejected
    bad = client.post("/api/auth/login", json={"token": "wrong-token"})
    assert bad.status_code == 401

    # Correct token sets HttpOnly cookie and unlocks protected API + status
    good = client.post("/api/auth/login", json={"token": "audit-secret-token-2026"})
    assert good.status_code == 200
    body = good.json()
    assert body["authenticated"] is True
    assert body["user"]["role"] == "ADMIN"
    assert body["operator"]["role"] == "ADMIN"
    assert admin_auth.ADMIN_SESSION_COOKIE in client.cookies

    st1 = client.get("/api/auth/status").json()
    assert st1["authenticated"] is True
    assert client.get("/api/protected/ping").status_code == 200
    assert client.post("/api/auth/refresh").status_code == 200

    # Logout clears cookie and revokes browser session
    assert client.post("/api/auth/logout").status_code == 200
    st2 = client.get("/api/auth/status").json()
    assert st2["authenticated"] is False
    assert client.get("/api/protected/ping").status_code == 401


# ---------------------------------------------------------------------------
# 2. Health QMT Probe Guard, Briefing OpenAPI Gate & Pruning, Replay Nonce
# ---------------------------------------------------------------------------

def test_health_qmt_capabilities_force_cannot_bypass_unconfigured_guard(monkeypatch):
    monkeypatch.setenv("PROBIGA_ADMIN_AUTH_ENABLED", "true")
    monkeypatch.setenv("PROBIGA_ADMIN_TOKEN", "audit-secret-token-2026")
    app = FastAPI()
    app.include_router(health.router, prefix="/api")
    client = TestClient(app)

    with patch("integrations.qmt.bridge.is_probe_runtime_configured", return_value=False), \
            patch("integrations.qmt.diagnostics.capabilities", return_value={"ok": True}) as mock_caps, \
            patch("integrations.qmt.diagnostics.core_probe", return_value={"ok": True}) as mock_probe:
        r1 = client.get("/api/health/qmt-capabilities?force=true")
        r2 = client.get("/api/health/qmt-core-probe?force=true")
        assert r1.status_code == 200 and r1.json()["status"] == "external_windows_collector"
        assert r2.status_code == 200 and r2.json()["status"] == "external_windows_collector"
        mock_caps.assert_not_called()
        mock_probe.assert_not_called()

        # Authenticated operator can still trigger explicit local force probe
        r3 = client.get(
            "/api/health/qmt-capabilities?force=true",
            headers={"X-ProBigA-Admin-Token": "audit-secret-token-2026"},
        )
        assert r3.status_code == 200 and r3.json()["ok"] is True
        mock_caps.assert_called_once()


def test_briefing_openapi_disabled_returns_503_and_prunes_unrelated_schemas(monkeypatch):
    app = FastAPI()
    app.include_router(briefing_router_mod.router, prefix="/api")

    @app.post("/api/internal-only")
    def internal_only(payload: _UnrelatedInternalSecretModel):
        return payload

    client = TestClient(app)

    monkeypatch.setattr(
        briefing_router_mod,
        "get_briefing_tools_config",
        lambda: {"enabled": False, "base_url": "http://127.0.0.1:8000", "auth_header": "X-API-Key", "token": ""},
    )
    assert client.get("/api/briefing-tools/openapi.json").status_code == 503

    monkeypatch.setattr(
        briefing_router_mod,
        "get_briefing_tools_config",
        lambda: {"enabled": True, "base_url": "http://127.0.0.1:8000", "auth_header": "X-API-Key", "token": ""},
    )
    resp = client.get("/api/briefing-tools/openapi.json")
    assert resp.status_code == 200
    schema = resp.json()
    assert all(p.startswith("/api/briefing-tools") for p in schema["paths"])
    exported_schemas = schema.get("components", {}).get("schemas", {})
    assert "_UnrelatedInternalSecretModel" not in exported_schemas


def test_qmt_ingest_nonce_replay_is_rejected():
    qmt_ingest._SEEN_NONCES.clear()
    qmt_ingest._register_nonce_or_reject("nonce-unique-1")
    with pytest.raises(QmtLinuxIngestProtocolError, match="already used"):
        qmt_ingest._register_nonce_or_reject("nonce-unique-1")


def test_broad_etf_flow_xlsx_decompression_cap_rejects_oversized_sheet(monkeypatch):
    monkeypatch.setattr(broad_etf_flow, "_MAX_XLSX_SHEET_XML_BYTES", 128)
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("xl/worksheets/sheet1.xml", "<worksheet>" + ("A" * 512) + "</worksheet>")
    with pytest.raises(ValueError, match="exceeds"):
        broad_etf_flow._xlsx_inline_rows(buf.getvalue())


# ---------------------------------------------------------------------------
# 3. Hot Data AI Screen SQL Hardening, Daily Review Print XSS, Scheduler Validation
# ---------------------------------------------------------------------------

def test_ai_screen_sql_validator_allows_safe_query_and_blocks_injection():
    safe = hot_data._validate_ai_screen_sql(
        "SELECT stock_code, close FROM sm_stock_kline WHERE trade_date = '2026-12-01' ORDER BY close DESC",
        max_limit=25,
    )
    assert "MAX_EXECUTION_TIME(10000)" in safe
    assert safe.rstrip().endswith("LIMIT 25")

    clamped = hot_data._validate_ai_screen_sql(
        "SELECT stock_code FROM sm_stock_kline LIMIT 9999",
        max_limit=30,
    )
    assert clamped.rstrip().endswith("LIMIT 30")

    bad_queries = [
        "DROP TABLE sm_stock_kline",
        "SELECT * FROM sm_stock_kline; DELETE FROM st_sim_position",
        "SELECT * FROM mysql.user",
        "SELECT * FROM st_scheduled_tasks",
        "SELECT * FROM stock_analysis_result",
        "SELECT SLEEP(5) FROM sm_stock_kline",
        "SELECT * FROM sm_stock_kline -- comment",
        "SELECT * FROM sm_stock_kline /* inline */",
    ]
    for q in bad_queries:
        with pytest.raises(ValueError):
            hot_data._validate_ai_screen_sql(q, max_limit=20)


def test_daily_review_print_validates_date_and_escapes_xss():
    app = FastAPI()
    app.include_router(hot_data.router, prefix="/api")
    client = TestClient(app)

    assert client.get("/api/hot-data/daily-review/print?review_date=../../etc/passwd").status_code == 400

    fake_row = {
        "review_date": "2026-12-01",
        "title": "复盘<script>alert(1)</script>",
        "summary": "摘要<img src=x onerror=alert(2)>",
        "review_content": "## 标题\n正文<script>evil()</script>",
        "market_summary": "市场<svg onload=alert(3)>",
        "created_at": "2026-12-01 20:00:00",
    }
    with patch.object(hot_data, "_read_sql", return_value=[fake_row]):
        resp = client.get("/api/hot-data/daily-review/print?review_date=2026-12-01")
    assert resp.status_code == 200
    assert "<script>" not in resp.text
    assert "<img src=x" not in resp.text
    assert "&lt;img src=x onerror=alert(2)&gt;" in resp.text


def test_scheduler_cron_and_date_param_validation():
    app = FastAPI()
    app.include_router(scheduler.router, prefix="/api")
    client = TestClient(app)

    assert client.post("/api/scheduler/tasks/1/cron?cron_time=99:99").status_code == 422
    assert client.post("/api/scheduler/tasks/1/cron?cron_time=09:30;DROP").status_code == 422
    assert client.post("/api/scheduler/tasks/1/date-param?date_param=2026-13-45").status_code == 422


# ---------------------------------------------------------------------------
# 4. Trading V2 Fixes (Reconciliation, Matcher, Planner, Ledger)
# ---------------------------------------------------------------------------

def test_reconciliation_chains_same_second_out_of_order_cash_entries():
    t0 = datetime(2026, 12, 1, 9, 35, 0)
    # 3 ledger entries in the exact same second returned out of sequence by DB
    row1 = {"entry_id": "e1", "occurred_at": t0, "amount": Decimal("-1000"), "balance_after": Decimal("99000")}
    row2 = {"entry_id": "e2", "occurred_at": t0, "amount": Decimal("-2000"), "balance_after": Decimal("97000")}
    row3 = {"entry_id": "e3", "occurred_at": t0, "amount": Decimal("500"), "balance_after": Decimal("97500")}
    ordered = reconciliation._order_cash_ledger_chain([row3, row1, row2])
    assert [r["entry_id"] for r in ordered] == ["e1", "e2", "e3"]
    running = Decimal("100000")
    for r in ordered:
        running += r["amount"]
        assert running == r["balance_after"]


def test_trading_v2_matcher_floors_partial_buy_fill_to_100_share_lots():
    pm = matcher.PaperMatcher()
    now = datetime(2026, 12, 1, 10, 0, 0)
    quote = Quote(
        stock_code="600519",
        quote_at=now - timedelta(seconds=1),
        received_at=now,
        last_price=Decimal("10.00"),
        ask1=Decimal("10.00"),
        ask1_volume=500,
        bid1=Decimal("9.99"),
        bid1_volume=500,
        upper_limit=Decimal("11.00"),
        lower_limit=Decimal("9.00"),
        suspended=False,
        event_id="evt-1",
    )
    res = pm.match(
        side=OrderSide.BUY,
        remaining_quantity=300,
        approved_remaining_quantity=300,
        limit_price=Decimal("10.10"),
        quote=quote,
        now=now,
        tick_size=Decimal("0.01"),
        liquidity_quantity=150,  # would be 150 odd-lot without 100-share floor
    )
    assert res.status == "PARTIALLY_FILLED"
    assert res.fill_quantity == 100
    assert res.fill_quantity % 100 == 0


def test_trading_v2_planner_does_not_double_count_held_positions_in_pending_exposure():
    snap = AccountSnapshot(
        account_id="paper-main-v2",
        equity=Decimal("100000"),
        available_cash=Decimal("50000"),
        peak_equity=Decimal("100000"),
        current_market_value=Decimal("50000"),
        current_open_risk=Decimal("2000"),
        position_count=1,
        theme_position_counts={"AI": 1},
        theme_market_values={"AI": Decimal("50000")},
        reconciliation_status="MATCHED",
    )
    pending = [
        {"stock_code": "600519", "limit_price": Decimal("10"), "remaining_quantity": 200, "initial_stop": Decimal("9"), "theme_code": "AI"},
        {"stock_code": "000001", "limit_price": Decimal("10"), "remaining_quantity": 300, "initial_stop": Decimal("9"), "theme_code": "AI"},
    ]
    updated, codes = planner._reserve_pending_entry_exposure(snap, pending, held_codes={"600519"})
    assert codes == {"600519", "000001"}
    assert updated.position_count == 2
    assert updated.theme_position_counts["AI"] == 2
    assert updated.available_cash == Decimal("45000")


def test_trading_v2_ledger_equity_raises_on_missing_price_instead_of_zero():
    book = ledger.LedgerBook(initial_cash=Decimal("100000"))
    fee_profile = ledger.FeeProfile(
        version="test",
        buy_commission_rate=Decimal("0.0003"),
        sell_commission_rate=Decimal("0.0003"),
        minimum_commission=Decimal("5.00"),
        stamp_tax_sell_rate=Decimal("0.0005"),
    )
    book.apply_fill(
        fill_id="f1",
        idempotency_key="ik-1",
        order_id="o1",
        stock_code="600519",
        side=OrderSide.BUY,
        quantity=100,
        price=Decimal("10.00"),
        trade_date=date(2026, 12, 1),
        filled_at=datetime(2026, 12, 1, 9, 35, 0),
        fee_profile=fee_profile,
        settlement_date=date(2026, 12, 2),
    )
    with pytest.raises(ValueError, match="missing valuation price"):
        book.equity({})
    assert book.equity({"600519": Decimal("11.00")}) == book.cash_balance + Decimal("1100.00")


# ---------------------------------------------------------------------------
# 5. Sim Trade Engine Fixes
# ---------------------------------------------------------------------------

def test_sim_trade_calc_shares_returns_zero_when_budget_below_one_lot():
    assert sim_trade_engine._calc_shares(100.0, 5000) == 0
    assert sim_trade_engine._calc_shares(10.0, 2500) == 200
    assert sim_trade_engine._calc_shares(0.0, 10000) == 0


def test_sim_trade_limit_checks_respect_board_thresholds():
    assert sim_trade_engine._is_near_limit_up({"stock_code": "600519", "change_pct": 9.8}) is True
    assert sim_trade_engine._is_near_limit_up({"stock_code": "300750", "change_pct": 9.8}) is False
    assert sim_trade_engine._is_near_limit_up({"stock_code": "300750", "change_pct": 19.8}) is True
    assert sim_trade_engine._is_near_limit_down({"stock_code": "600001", "short_name": "ST测试", "change_pct": -4.8}) is True
    assert sim_trade_engine._is_near_limit_down({"stock_code": "830799", "change_pct": -20.0}) is False
    assert sim_trade_engine._is_near_limit_down({"stock_code": "830799", "change_pct": -29.8}) is True


def test_sim_trade_execute_sell_records_sell_leg_fee_only_in_flow():
    captured_sql = []

    def fake_exec(sql, params=None, connection=None):
        captured_sql.append((sql, dict(params or {})))

    with patch.object(sim_trade_engine, "_ensure_tables"), \
            patch.object(sim_trade_engine, "_exec_sql", side_effect=fake_exec):
        engine_obj = sim_trade_engine.SimTradeEngine()
        engine_obj.execute_sell(
            {
                "position_id": 1,
                "stock_code": "600519",
                "short_name": "贵州茅台",
                "strategy_type": "short",
                "trade_mode": "live",
                "sell_price": 12.0,
                "shares": 1000,
                "profit": 1800.0,
                "profit_rate": 18.0,
                "fee": 25.0,
                "sell_fee": 15.0,
                "holding_days": 3,
                "reason": "take_profit",
                "sell_date": "2026-12-01",
                "sell_time": "10:00:00",
            },
            connection=MagicMock(),
        )
    pos_update = [p for s, p in captured_sql if "UPDATE st_sim_position" in s][0]
    flow_insert = [p for s, p in captured_sql if "INSERT INTO st_trade_flow" in s][0]
    assert pos_update["fee"] == 25.0
    assert flow_insert["fee"] == 15.0


def test_sim_trade_forward_minute_sell_excludes_trade_date_from_prior_max_lookup():
    holding = {
        "id": 42,
        "stock_code": "600519",
        "short_name": "贵州茅台",
        "strategy_type": "short_term",
        "buy_price": 10.0,
        "buy_shares": 1000,
        "buy_date": date(2026, 11, 28),
        "buy_time": "09:35:00",
        "buy_amount": 10000.0,
        "ai_score": 85.0,
    }
    captured_args = []

    def fake_max(code, start_d, end_d):
        captured_args.append((code, start_d, end_d))
        return 10.5

    with patch.object(sim_trade_engine, "_ensure_tables"), \
            patch.object(sim_trade_engine, "_read_sql", return_value=[holding]), \
            patch.object(sim_trade_engine, "get_minute_prices", return_value=[{"price": 10.1, "trade_time": "09:31:00", "change_pct": 1.0}]), \
            patch.object(sim_trade_engine, "get_max_stock_minute_price", side_effect=fake_max):
        engine_obj = sim_trade_engine.SimTradeEngine()
        engine_obj.forward_check_sell_by_minute("2026-12-01")
    assert captured_args == [("600519", "2026-11-28", "2026-11-30")]


# ---------------------------------------------------------------------------
# 6. Previously Untested Core Active Modules
# ---------------------------------------------------------------------------

def test_manifest_signal_math_qualification_gates():
    manifest = {
        "paper_trial_routing": {
            "hard_block_flags": ["suspended", "st_risk"],
            "strategy_block_flags": {"main_wave": ["weak_trend"]},
        },
        "strategies": [
            {"key": "main_wave", "parameters": {"min_score": 70, "confirm_score": 80}},
        ],
    }
    base_row = {
        "publication_status": "ACTIVE",
        "recommend_status": "ALLOW",
        "signal_status": "CONFIRM",
        "event_risk_level": "LOW",
        "chase_risk_status": "ALLOW",
        "ordinary_buy_eligible": 1,
        "data_quality_flags": "[]",
    }
    sell_res = manifest_signal_math.strategy_signal_basis(
        {**base_row, "publication_status": "PENDING", "signal_status": "SELL_ALERT"},
        "main_wave",
        50.0,
        manifest=manifest,
    )
    assert sell_res["direction"] == "SELL" and sell_res["hard_block"] is False

    pending_res = manifest_signal_math.strategy_signal_basis(
        {**base_row, "publication_status": "PENDING"},
        "main_wave",
        85.0,
        manifest=manifest,
    )
    assert pending_res["direction"] == "HOLD" and pending_res["hard_block"] is True

    strat_res = manifest_signal_math.strategy_signal_basis(
        {**base_row, "data_quality_flags": '["weak_trend"]'},
        "main_wave",
        85.0,
        manifest=manifest,
    )
    assert strat_res["direction"] == "HOLD" and strat_res["hard_block"] is False

    buy_res = manifest_signal_math.strategy_signal_basis(
        {**base_row, "main_wave_signal": "BUY_READY"},
        "main_wave",
        72.0,
        manifest=manifest,
    )
    assert buy_res["direction"] == "BUY" and buy_res["hard_block"] is False


def test_multi_strategy_router_regime_and_risk_gates():
    base_sig = {
        "strategy_key": "sector_preheat",
        "signal_direction": "BUY",
        "signal_status": "READY",
        "gate_status": "PASS",
        "risk_level": "LOW",
        "raw_score": 84.0,
        "effective_weight": 0.4,
    }
    assert multi_strategy_router.evaluate_signal_route(base_sig, "EXTREME")["eligible"] is False
    assert multi_strategy_router.evaluate_signal_route({**base_sig, "risk_level": "HIGH"}, "NORMAL")["eligible"] is False

    ok = multi_strategy_router.evaluate_signal_route(base_sig, "NORMAL")
    assert ok["eligible"] is True
    assert ok["opening_target_fraction"] == 0.4
    assert ok["competition_score"] > 0


def test_accounting_evidence_lot_snapshot_invariants_and_hash_determinism():
    t0 = datetime(2026, 12, 1, 9, 35, 0, tzinfo=timezone.utc)
    kwargs = dict(
        lot_id="lot-1",
        account_id="paper-main-v2",
        stock_code="600519",
        theme_code="AI",
        strategy_version="v2.1",
        opened_fill_id="fill-1",
        opened_trade_date=date(2026, 12, 1),
        settlement_date=date(2026, 12, 2),
        original_quantity=200,
        remaining_quantity=200,
        cost_price=Decimal("10.123456"),
        allocated_buy_fee=Decimal("5.00"),
        position_state=PositionState.VALID,
        approved_target_quantity=200,
        add_count=0,
        initial_stop=Decimal("9.500000"),
        protective_stop=Decimal("9.500000"),
        invalidation_condition="close < 9.5",
        version=1,
        created_at=t0,
    )
    snap_a = accounting_evidence.LotSnapshot(**kwargs)
    snap_b = accounting_evidence.LotSnapshot(**kwargs)
    assert snap_a.snapshot_hash == snap_b.snapshot_hash
    assert len(snap_a.snapshot_hash) == 64

    with pytest.raises(ValueError, match="settlement_date"):
        accounting_evidence.LotSnapshot(**{**kwargs, "settlement_date": date(2026, 11, 30)})
    with pytest.raises(ValueError, match="remaining quantity"):
        accounting_evidence.LotSnapshot(**{**kwargs, "remaining_quantity": 300})
    with pytest.raises(ValueError, match="CLOSED"):
        accounting_evidence.LotSnapshot(**{**kwargs, "remaining_quantity": 0})


def test_trading_v3_position_sync_transitions_hard_stop_position():
    sq_engine = create_engine("sqlite:///:memory:")
    with sq_engine.begin() as conn:
        conn.execute(text("""
            CREATE TABLE st_position_lot_v2 (
                account_id TEXT, stock_code TEXT, opened_trade_date DATE,
                remaining_quantity INT, settlement_date DATE, cost_price REAL,
                add_count INT, protective_stop REAL, strategy_version TEXT, opened_fill_id TEXT
            )
        """))
        conn.execute(text("CREATE TABLE st_fill_v2 (fill_id TEXT, order_id TEXT)"))
        conn.execute(text("CREATE TABLE st_order_v2 (order_id TEXT, intent_id TEXT)"))
        conn.execute(text("CREATE TABLE st_trade_intent_v2 (intent_id TEXT, reason_code TEXT, evidence_json TEXT)"))
        conn.execute(text("""
            CREATE TABLE st_position_state_v3 (
                position_state_id TEXT, account_id TEXT, stock_code TEXT,
                short_name TEXT, state TEXT, quantity INT, sellable_quantity INT,
                average_cost REAL, current_weight REAL, target_weight REAL,
                entry_date DATE, add_count INT, thesis_version TEXT,
                invalidation_json TEXT, last_action TEXT,
                last_reason_code TEXT, last_reason TEXT, updated_at DATETIME,
                PRIMARY KEY (account_id, stock_code)
            )
        """))
        conn.execute(text("""
            INSERT INTO st_position_lot_v2 VALUES
            ('paper-main-v2', '600519', '2026-11-28', 200, '2026-11-29', 10.0, 0, 9.5, 'v3', 'f1')
        """))

    class _SqliteUpsertAdapter:
        def __init__(self, inner):
            self._inner = inner

        def execute(self, stmt, params=None):
            sql = str(stmt)
            if "ON DUPLICATE KEY UPDATE" in sql:
                sql = sql.split("ON DUPLICATE KEY UPDATE")[0]
                sql = sql.replace("INSERT INTO st_position_state_v3", "INSERT OR REPLACE INTO st_position_state_v3")
                stmt = text(sql)
            return self._inner.execute(stmt, params or {})

    class _AdapterEngine:
        def begin(self):
            ctx = sq_engine.begin()

            class _Wrap:
                def __enter__(self):
                    return _SqliteUpsertAdapter(ctx.__enter__())

                def __exit__(self, *args):
                    return ctx.__exit__(*args)

            return _Wrap()

    result = position_sync.sync_position_states(
        _AdapterEngine(),
        trade_date=date(2026, 12, 1),
        equity=100000.0,
        stocks=[{
            "stock_code": "600519",
            "stock_name": "贵州茅台",
            "price": 9.2,
            "latest_low": 9.1,
            "latest_trade_date": "2026-12-01",
            "close_above_ma20": False,
            "ma20_above_ma60": False,
        }],
        forecasts=[],
        targets=[],
        hypotheses=[],
    )
    assert result["status"] == "ok"
    assert result["updated_count"] == 1
    assert result["transitions"][0]["action"] == "SELL_ALL"
    with sq_engine.connect() as conn:
        row = conn.execute(text("SELECT state, last_action FROM st_position_state_v3 WHERE stock_code='600519'")).mappings().one()
    assert row["last_action"] == "SELL_ALL"

    def transition(day, low):
        result = position_sync.sync_position_states(
            _AdapterEngine(), trade_date=day, equity=100000.0, forecasts=[], targets=[],
            stocks=[{"stock_code": "600519", "price": 10.0, "latest_low": low,
                     "latest_trade_date": day.isoformat(), "close_above_ma20": True, "ma20_above_ma60": True}],
        )
        return result["transitions"][0]["action"]

    # A fresh opening must not inherit the stale EXIT. Its own T+1 stop
    # persists across later healthy closes while any of that lot remains.
    with sq_engine.begin() as conn:
        conn.execute(text("UPDATE st_position_lot_v2 SET opened_fill_id='f2', "
                          "opened_trade_date='2026-12-02', settlement_date='2026-12-03'"))
    assert transition(date(2026, 12, 2), 9.2) == "WAIT_SELLABLE"
    assert transition(date(2026, 12, 3), 9.8) == "SELL_ALL"
    with sq_engine.begin() as conn:
        conn.execute(text("UPDATE st_position_lot_v2 SET remaining_quantity=100"))
    assert transition(date(2026, 12, 4), 9.8) == "SELL_ALL"
    with sq_engine.begin() as conn:
        conn.execute(text("UPDATE st_position_lot_v2 SET opened_fill_id='f3'"))
    assert transition(date(2026, 12, 4), 9.8) == "HOLD"


# ---------------------------------------------------------------------------
# 7. Frontend-Fetch-to-FastAPI Route & Method Contract Test
# ---------------------------------------------------------------------------

def _extract_fastapi_routes() -> list[tuple[str, str]]:
    routes: list[tuple[str, str]] = []

    def _str(node):
        return node.value if isinstance(node, ast.Constant) and isinstance(node.value, str) else None

    def _scan(path: Path, extra_prefix: str = ""):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        prefixes: dict[str, str] = {}
        for node in ast.walk(tree):
            if isinstance(node, ast.Assign) and isinstance(node.value, ast.Call):
                fn = node.value.func
                name = fn.id if isinstance(fn, ast.Name) else (fn.attr if isinstance(fn, ast.Attribute) else "")
                if name == "APIRouter":
                    pref = ""
                    for kw in node.value.keywords:
                        if kw.arg == "prefix":
                            pref = _str(kw.value) or ""
                    for t in node.targets:
                        if isinstance(t, ast.Name):
                            prefixes[t.id] = extra_prefix + pref
        for node in ast.walk(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                for dec in node.decorator_list:
                    if isinstance(dec, ast.Call) and isinstance(dec.func, ast.Attribute):
                        obj = dec.func.value
                        if isinstance(obj, ast.Name) and obj.id in prefixes:
                            method = dec.func.attr.upper()
                            if method in {"GET", "POST", "PUT", "DELETE", "PATCH", "WEBSOCKET"}:
                                sub = _str(dec.args[0]) if dec.args else ""
                                if sub is not None:
                                    full = (prefixes[obj.id].rstrip("/") + "/" + sub.lstrip("/")).rstrip("/") or "/"
                                    if full.startswith("/api/api/"):
                                        full = full[4:]
                                    routes.append((method, full))

    for p in sorted((ROOT / "server/api/routers").glob("*.py")):
        _scan(p, extra_prefix="/api")
    _scan(ROOT / "server/briefing_tools/router.py", extra_prefix="/api")
    _scan(ROOT / "server/api/market_dashboard_stream.py", extra_prefix="/api")
    return routes


def test_frontend_static_api_fetches_match_registered_fastapi_routes_and_methods():
    routes = _extract_fastapi_routes()
    assert len(routes) >= 250

    def _match(method: str, url: str) -> str:
        clean = url.split("?")[0].rstrip("/")
        hits = []
        for rm, rp in routes:
            pat = "^" + re.sub(r"\{[^}]+\}", "[^/]+", rp.rstrip("/")) + "$"
            if re.match(pat, clean) or (url.endswith("/") and rp.startswith(url)):
                hits.append(rm)
        if not hits:
            return "MISSING_PATH"
        if method not in hits and not url.endswith("/"):
            return f"METHOD_MISMATCH({method} not in {hits})"
        return "OK"

    problems = []
    for p in sorted((ROOT / "server/static/js").glob("*.js")):
        if p.name.endswith(".min.js"):
            continue
        src = p.read_text(encoding="utf-8", errors="ignore")
        assert "/api/sim-trade/automation-status" not in src
        for m in re.finditer(
            r"(fetch(?:Json|RawJsonWithTimeout)?)\(\s*(['\"])(/api/[a-zA-Z0-9_/-]+)\2([^;]{0,200})",
            src,
        ):
            _, _, url, tail = m.groups()
            if tail.lstrip().startswith("+") and url in {"/api/v2", "/api/v3"}:
                continue
            mm = re.search(r"method\s*:\s*['\"](GET|POST|PUT|DELETE|PATCH)['\"]", tail, re.I)
            method = mm.group(1).upper() if mm else "GET"
            status = _match(method, url)
            if status != "OK":
                line_no = src[:m.start()].count("\n") + 1
                problems.append(f"{p.name}:{line_no} {method} {url} -> {status}")

    assert problems == []

    # Specifically guard previously broken scheduler mutations (must send POST)
    app_js = (ROOT / "server/static/js/app.js").read_text(encoding="utf-8")
    for suffix in ("/cron?cron_time=", "/date-param?date_param=", "/toggle"):
        idx = app_js.find(suffix)
        assert idx != -1, f"missing {suffix} in app.js"
        snippet = app_js[idx : idx + 220]
        assert re.search(r"method\s*:\s*['\"]POST['\"]", snippet), f"{suffix} must use POST"
