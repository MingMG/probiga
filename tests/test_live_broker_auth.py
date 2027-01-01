"""Tests for unconditional authentication on /api/live-broker/* endpoints."""
from __future__ import annotations

import json

from fastapi import FastAPI
from fastapi.testclient import TestClient

from server.api.admin_auth import ADMIN_SESSION_COOKIE, issue_operator_session_cookie_value
from server.api.routers import live_broker


def _build_client(monkeypatch, *, admin_token="op-secret-123", bridge_token="bridge-secret-456", ai_token="ai-only-secret-789"):
    # Even when global PROBIGA_ADMIN_AUTH_ENABLED is False, /api/live-broker/* must require auth.
    monkeypatch.setattr(
        live_broker,
        "get_admin_auth_config",
        lambda: {"enabled": False, "token": admin_token},
    )
    monkeypatch.setattr(
        live_broker,
        "get_ai_bridge_config",
        lambda: {"token": ai_token, "lease_seconds": 900},
    )
    if bridge_token is not None:
        monkeypatch.setenv("PROBIGA_LIVE_BROKER_TOKEN", bridge_token)
    else:
        monkeypatch.delenv("PROBIGA_LIVE_BROKER_TOKEN", raising=False)
    monkeypatch.setattr(live_broker, "get_engine", lambda: object())
    monkeypatch.setattr(live_broker, "get_live_broker_status", lambda _e: {"status": "ok", "live_switch_enabled": False})
    monkeypatch.setattr(live_broker, "update_live_broker_switch", lambda _e, **kw: {"status": "ok", **kw})
    monkeypatch.setattr(live_broker, "submit_semi_auto_order", lambda _e, **kw: {"status": "queued", **kw})
    monkeypatch.setattr(live_broker, "cancel_queued_order", lambda _e, uid: {"status": "cancelled", "order_uid": uid})
    monkeypatch.setattr(live_broker, "sync_from_bigqmt_bridge", lambda _e, **kw: {"status": "synced", "live_switch_enabled": False})
    monkeypatch.setattr(live_broker, "ack_bridge_order", lambda _e, **kw: {"status": "acked", **kw})
    monkeypatch.setattr(live_broker, "scan_live_triggers", lambda _e, **kw: {"status": "ok", "triggers": []})
    monkeypatch.setattr(live_broker, "confirm_live_trigger", lambda _e, uid: {"status": "confirmed", "trigger_uid": uid})
    monkeypatch.setattr(live_broker, "dismiss_live_trigger", lambda _e, uid: {"status": "dismissed", "trigger_uid": uid})

    app = FastAPI()
    app.include_router(live_broker.router, prefix="/api")
    return TestClient(app)


def test_anonymous_requests_rejected_even_when_global_auth_disabled(monkeypatch):
    client = _build_client(monkeypatch)
    assert client.get("/api/live-broker/status").status_code == 401
    assert client.post("/api/live-broker/switch", json={"enabled": True}).status_code == 401
    assert client.post("/api/live-broker/order", json={
        "stock_code": "000001", "side": "BUY", "quantity": 100, "limit_price": 10.5,
    }).status_code == 401
    assert client.post("/api/live-broker/order/ord12345678/cancel").status_code == 401
    assert client.post("/api/live-broker/bridge/sync", json={"account_mask": "1234"}).status_code == 401
    assert client.post("/api/live-broker/bridge/order-ack", json={
        "order_uid": "ord12345678", "status": "FILLED",
    }).status_code == 401
    assert client.post("/api/live-broker/triggers/scan").status_code == 401
    assert client.post("/api/live-broker/triggers/trg12345678/confirm").status_code == 401
    assert client.post("/api/live-broker/triggers/trg12345678/dismiss").status_code == 401


def test_operator_and_bridge_token_separation(monkeypatch):
    client = _build_client(monkeypatch)
    op_hdr = {"X-ProBigA-Admin-Token": "op-secret-123"}
    br_hdr = {"X-ProBigA-Bridge-Token": "bridge-secret-456"}

    # Operator token accesses operator routes and bridge routes.
    assert client.get("/api/live-broker/status", headers=op_hdr).status_code == 200
    assert client.post("/api/live-broker/switch", json={"enabled": False}, headers=op_hdr).status_code == 200
    assert client.post("/api/live-broker/bridge/sync", json={"account_mask": "1234"}, headers=op_hdr).status_code == 200

    # Signed operator session cookie accesses operator routes.
    cookie_val, _ = issue_operator_session_cookie_value("op-secret-123")
    assert client.get("/api/live-broker/status", cookies={ADMIN_SESSION_COOKIE: cookie_val}).status_code == 200

    # Dedicated live-broker token accesses /bridge/* ONLY, never /switch or /order or /status.
    assert client.post("/api/live-broker/bridge/sync", json={"account_mask": "1234"}, headers=br_hdr).status_code == 200
    assert client.post("/api/live-broker/bridge/order-ack", json={
        "order_uid": "ord12345678", "status": "SUBMITTED",
    }, headers=br_hdr).status_code == 200
    # AI worker token MUST NEVER access live-broker bridge endpoints!
    assert client.post("/api/live-broker/bridge/sync", json={"account_mask": "1234"}, headers={"X-ProBigA-Bridge-Token": "ai-only-secret-789"}).status_code == 401
    assert client.post("/api/live-broker/switch", json={"enabled": True}, headers=br_hdr).status_code == 401
    assert client.post("/api/live-broker/order", json={
        "stock_code": "000001", "side": "BUY", "quantity": 100, "limit_price": 10.5,
    }, headers=br_hdr).status_code == 401
    assert client.get("/api/live-broker/status", headers=br_hdr).status_code == 401


def test_missing_tokens_fail_closed_503(monkeypatch):
    client = _build_client(monkeypatch, admin_token=None, bridge_token=None)
    assert client.get("/api/live-broker/status").status_code == 503
    assert client.post("/api/live-broker/bridge/sync", json={}).status_code == 503


def test_gj_live_relay_sends_bridge_token(monkeypatch):
    from tools import gj_live_relay

    captured = {}

    class FakeResp:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def read(self):
            return json.dumps({"ok": True}).encode("utf-8")

    def fake_urlopen(req, timeout=10):
        captured["headers"] = dict(req.header_items())
        return FakeResp()

    monkeypatch.setenv("PROBIGA_LIVE_BROKER_TOKEN", "live-br-tok-999")
    monkeypatch.setenv("PROBIGA_AI_BRIDGE_TOKEN", "ai-tok-should-not-be-used")
    monkeypatch.delenv("PROBIGA_ADMIN_TOKEN", raising=False)
    monkeypatch.setattr(gj_live_relay.urllib.request, "urlopen", fake_urlopen)
    out = gj_live_relay._post_json("https://example.invalid/api/live-broker/bridge/sync", {"cash": 1.0})
    assert out == {"ok": True}
    assert captured["headers"].get("X-probiga-live-broker-token") == "live-br-tok-999"


def test_full_app_middleware_allows_live_broker_token_only_on_bridge_routes(monkeypatch):
    from server.api.main import app as prod_app
    from server.common.config import Settings, get_settings

    monkeypatch.setitem(Settings.model_config, "env_file", None)
    monkeypatch.setenv("PROBIGA_ADMIN_AUTH_ENABLED", "true")
    monkeypatch.setenv("PROBIGA_ADMIN_TOKEN", "op-prod-123")
    monkeypatch.setenv("PROBIGA_LIVE_BROKER_TOKEN", "relay-prod-456")
    monkeypatch.setenv("PROBIGA_AI_BRIDGE_TOKEN", "ai-prod-789")
    get_settings.cache_clear()
    monkeypatch.setattr(live_broker, "get_engine", lambda: object())
    monkeypatch.setattr(live_broker, "sync_from_bigqmt_bridge", lambda _e, **kw: {"status": "synced", "live_switch_enabled": False})
    monkeypatch.setattr(live_broker, "get_live_broker_status", lambda _e: {"status": "ok", "live_switch_enabled": False})
    try:
        client = TestClient(prod_app)
        assert client.post("/api/live-broker/bridge/sync", json={"account_mask": "1234"}).status_code == 401
        assert client.post("/api/live-broker/bridge/sync", json={"account_mask": "1234"}, headers={"X-ProBigA-Live-Broker-Token": "ai-prod-789"}).status_code == 401
        assert client.post("/api/live-broker/bridge/sync", json={"account_mask": "1234"}, headers={"X-ProBigA-Live-Broker-Token": "relay-prod-456"}).status_code == 200
        assert client.get("/api/live-broker/status", headers={"X-ProBigA-Live-Broker-Token": "relay-prod-456"}).status_code == 401
    finally:
        get_settings.cache_clear()
