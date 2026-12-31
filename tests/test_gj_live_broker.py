"""Unit tests for Guojin QMT semi-auto live broker triple-lock risk gate."""

import json
import sys
from datetime import datetime, timedelta
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine

from server.engine import gj_live_broker as broker
from server.engine.gj_live_broker import evaluate_order_risk_gate
from tools import PROBIGA_LIVE_BROKER as qmt, gj_live_relay as relay, gj_qmt_live_bridge as mini


def test_risk_gate_blocks_when_switch_off():
    ok, reasons = evaluate_order_risk_gate(
        live_switch_enabled=False,
        stock_code="002368",
        side="BUY",
        quantity=100,
        limit_price=14.32,
        max_single_order_yuan=20000,
        max_daily_buy_yuan=50000,
        today_buy_yuan=0,
        max_daily_loss_pct=2.0,
        current_drawdown_pct=0.0,
        has_recent_duplicate=False,
    )
    assert not ok
    assert any("总开关未开启" in r for r in reasons)


def test_risk_gate_enforces_lot_size_caps_and_circuit_breaker():
    ok_lot, r_lot = evaluate_order_risk_gate(
        live_switch_enabled=True, stock_code="002368", side="BUY", quantity=150, limit_price=10.0,
        max_single_order_yuan=20000, max_daily_buy_yuan=50000, today_buy_yuan=0,
        max_daily_loss_pct=2.0, current_drawdown_pct=0.0, has_recent_duplicate=False,
    )
    assert not ok_lot and any("100 股" in r for r in r_lot)

    ok_cap, r_cap = evaluate_order_risk_gate(
        live_switch_enabled=True, stock_code="002368", side="BUY", quantity=3000, limit_price=10.0,
        max_single_order_yuan=20000, max_daily_buy_yuan=50000, today_buy_yuan=0,
        max_daily_loss_pct=2.0, current_drawdown_pct=0.0, has_recent_duplicate=False,
    )
    assert not ok_cap and any("单笔上限" in r for r in r_cap)

    ok_dd_buy, r_dd = evaluate_order_risk_gate(
        live_switch_enabled=True, stock_code="002368", side="BUY", quantity=100, limit_price=10.0,
        max_single_order_yuan=20000, max_daily_buy_yuan=50000, today_buy_yuan=0,
        max_daily_loss_pct=2.0, current_drawdown_pct=2.5, has_recent_duplicate=False,
    )
    assert not ok_dd_buy and any("熔断" in r for r in r_dd)

    # Circuit breaker still permits SELL to cut losses!
    ok_dd_sell, _ = evaluate_order_risk_gate(
        live_switch_enabled=True, stock_code="002368", side="SELL", quantity=100, limit_price=10.0,
        max_single_order_yuan=20000, max_daily_buy_yuan=50000, today_buy_yuan=0,
        max_daily_loss_pct=2.0, current_drawdown_pct=2.5, has_recent_duplicate=False,
    )
    assert ok_dd_sell


def test_risk_gate_passes_valid_buy_and_blocks_duplicate():
    ok, reasons = evaluate_order_risk_gate(
        live_switch_enabled=True, stock_code="002368", side="BUY", quantity=500, limit_price=14.32,
        max_single_order_yuan=20000, max_daily_buy_yuan=50000, today_buy_yuan=10000,
        max_daily_loss_pct=2.0, current_drawdown_pct=0.5, has_recent_duplicate=False,
    )
    assert ok and reasons == []

    ok_dup, r_dup = evaluate_order_risk_gate(
        live_switch_enabled=True, stock_code="002368", side="BUY", quantity=500, limit_price=14.32,
        max_single_order_yuan=20000, max_daily_buy_yuan=50000, today_buy_yuan=10000,
        max_daily_loss_pct=2.0, current_drawdown_pct=0.5, has_recent_duplicate=True,
    )
    assert not ok_dup and any("重复下单" in r for r in r_dup)


def test_match_stock_ai_themes_by_code_and_keyword():
    from server.engine.solo_cockpit import _match_stock_ai_themes

    themes = [
        {"name": "AI海外链、算力与光通信", "rank_tier": "S", "score": 91, "stock_codes": {"300308"}, "keywords": ["算力", "光通信"]},
        {"name": "消费、文旅与服务业", "rank_tier": "A", "score": 87, "stock_codes": set(), "keywords": ["消费", "社会服务", "餐饮"]},
    ]
    m1 = _match_stock_ai_themes("300308", "中际旭创", "通信", themes)
    assert len(m1) == 1 and m1[0]["rank_tier"] == "S"

    m2 = _match_stock_ai_themes("000721", "西安饮食", "社会服务", themes)
    assert len(m2) == 1 and m2[0]["name"] == "消费、文旅与服务业"

    m3 = _match_stock_ai_themes("600000", "浦发银行", "银行", themes)
    assert m3 == []


@pytest.fixture
def account(monkeypatch):
    engine = create_engine("sqlite://")
    with engine.begin() as conn:
        conn.exec_driver_sql('''CREATE TABLE st_strategy_center_config (
            strategy_key TEXT PRIMARY KEY, enabled INT, base_weight REAL, config_json TEXT,
            version INT, updated_by TEXT, updated_at TEXT)''')
        conn.exec_driver_sql("CREATE TABLE si_trade_calendar (trade_date TEXT, trade_status INT)")
        conn.exec_driver_sql("INSERT INTO si_trade_calendar VALUES ('2026-12-30', 1)")
        broker._kv_set(conn, broker.KEY_CONFIG, {"live_switch_enabled": True})
    clock = [datetime(2026, 12, 30, 10, 30)]
    monkeypatch.setattr(broker, "_now_shanghai", lambda: clock[0])
    monkeypatch.setattr(broker, "is_live_broker_enabled", lambda: True)
    monkeypatch.setattr(broker, "scan_live_triggers", lambda *args, **kw: None)
    snapshot = dict(account_mask="00****1234", total_asset=50000, cash=20000, market_value=30000,
                    frozen_cash=0, positions=[{"stock_code": "000001", "qty": 500, "can_use_qty": 100}],
                    account_ref=qmt.account_reference("fixture"), bridge_instance="a" * 32,
                    bridge_mode="LIVE_ARMED", source_at=clock[0].replace(tzinfo=broker.SHANGHAI).timestamp())
    broker.sync_from_bigqmt_bridge(engine, **snapshot)
    yield engine, snapshot, clock
    engine.dispose()


def confirm(engine, snap, **overrides):
    ticket = dict(stock_code="000001", stock_name="fixture", side="BUY", quantity=100, limit_price=10.0,
                  confirmation_id="c" * 32, account_ref=snap["account_ref"])
    return broker.submit_semi_auto_order(engine, **{**ticket, **overrides})


def test_confirmation_rechecks_account_quantity_and_pending_reservations(account):
    engine, snapshot, _ = account
    assert not confirm(engine, snapshot, account_ref="b" * 64)["accepted"]
    assert not confirm(engine, snapshot, side="SELL", quantity=200)["accepted"]
    for price in (None, "10", float("nan"), float("inf")):
        assert not confirm(engine, snapshot, limit_price=price)["accepted"]
    assert confirm(engine, snapshot, quantity=1500)["accepted"]
    assert not confirm(engine, snapshot, stock_code="000002", confirmation_id="d" * 32, quantity=600)["accepted"]
    ticket = broker.get_live_broker_status(engine)["orders_today"][0]
    assert ticket["expires_at"] == "2026-12-30 10:33:00"
    assert ticket["status"] == "AWAITING_RECHECK"
    assert broker.cancel_queued_order(engine, ticket["order_uid"])["cancelled"]
    assert not confirm(engine, snapshot)["accepted"]
    assert not broker.sync_from_bigqmt_bridge(engine, **snapshot)["queued_orders"]


@pytest.mark.parametrize("change", [
    {"account_ref": "e" * 64}, {"bridge_instance": "b" * 32}, {"bridge_mode": "READONLY_SYNC"},
    {"cash": 999}, {"total_asset": 48000}, {"positions": []},
])
def test_dispatch_revalidates_new_snapshot(account, change):
    engine, snapshot, _ = account
    assert confirm(engine, snapshot, side="SELL" if "positions" in change else "BUY")["accepted"]
    res = broker.sync_from_bigqmt_bridge(engine, **{**snapshot, **change})
    assert not res["queued_orders"]
    if "account_ref" in change:
        assert broker.get_live_broker_status(engine)["orders_today"] == []
        assert not broker.sync_from_bigqmt_bridge(engine, **snapshot)["queued_orders"]
    assert broker.get_live_broker_status(engine)["orders_today"][0]["status"] == "BLOCKED"


def test_invalid_sync_preserves_account_and_peak(account):
    engine, snapshot, _ = account
    for change in ({"account_ref": ""}, {"source_at": 0}, {"source_at": snapshot["source_at"] + 1},
                   {"bridge_instance": ""}, {"total_asset": 0}):
        res = broker.sync_from_bigqmt_bridge(engine, **{**snapshot, "cash": 555, **change})
        assert not res["queued_orders"] and res["status"] == "blocked"
        assert broker.get_live_broker_status(engine)["account"]["cash"] == 20000
    broker.sync_from_bigqmt_bridge(engine, **dict(snapshot, account_ref="b"*64, total_asset=30000))
    res = broker.sync_from_bigqmt_bridge(engine, **dict(snapshot, total_asset=48000))
    assert res["peak_asset"] == 50000 and res["drawdown_pct"] == 4
    assert not confirm(engine, snapshot)["accepted"]


def test_unbound_and_expired_orders_never_dispatch(account):
    engine, snapshot, clock = account
    with engine.begin() as conn:
        broker._kv_set(conn, broker.KEY_ORDERS, [{"status": "QUEUED", "created_at": "2026-12-30 10:30:00"}])
    assert not broker.sync_from_bigqmt_bridge(engine, **snapshot)["queued_orders"]
    assert confirm(engine, snapshot)["accepted"]
    clock[0] += timedelta(minutes=3)
    snapshot["source_at"] += 180
    assert not broker.sync_from_bigqmt_bridge(engine, **snapshot)["queued_orders"]
    assert broker.get_live_broker_status(engine)["orders_today"][0]["status"] == "EXPIRED"


def test_only_one_dispatch_and_matching_receipt_can_resolve_unknown(account):
    engine, snapshot, clock = account
    uid = confirm(engine, snapshot)["order_uid"]
    response = broker.sync_from_bigqmt_bridge(engine, **snapshot)
    assert [o["order_uid"] for o in response["queued_orders"]] == [uid]
    assert not broker.cancel_queued_order(engine, uid)["cancelled"]
    assert not broker.sync_from_bigqmt_bridge(engine, **snapshot)["queued_orders"]
    assert not broker.sync_from_bigqmt_bridge(engine, **{**snapshot, "bridge_instance": "f" * 32})["queued_orders"]
    assert not broker.ack_bridge_order(engine, order_uid=uid, status="FILLED")["updated"]
    identity = {k: snapshot[k] for k in ("account_ref", "bridge_instance")}
    assert broker.ack_bridge_order(engine, order_uid=uid, status="UNKNOWN", **identity)["updated"]
    clock[0] += timedelta(days=1)
    snapshot["source_at"] += 86400
    assert broker.get_live_broker_status(engine)["unresolved_orders"][0]["order_uid"] == uid
    assert not broker.sync_from_bigqmt_bridge(engine, **snapshot)["queued_orders"]
    assert not confirm(engine, snapshot, confirmation_id="d" * 32)["accepted"]
    assert broker.ack_bridge_order(engine, order_uid=uid, status="FILLED", **identity)["updated"]
    assert not broker.ack_bridge_order(engine, order_uid=uid, status="SUBMITTED", **identity)["updated"]


def test_windows_preflight_blocks_changed_facts(account):
    engine, snapshot, _ = account
    confirm(engine, snapshot, side="SELL")
    inbox = broker.sync_from_bigqmt_bridge(engine, **snapshot)
    now = inbox["source_at"] = snapshot["source_at"]
    order, = inbox["queued_orders"]
    check = dict(order=order, inbox=inbox, account_ref=snapshot["account_ref"], instance=snapshot["bridge_instance"],
                 armed=True, now=now, total_asset=50000, cash=20000, positions=snapshot["positions"])
    assert not qmt.execution_rejection(**check)
    for change in ({"armed": False}, {"account_ref": "other"}, {"positions": []}, {"now": now + 46},
                   {"order": dict(order, expires_ts=now)}, {"inbox": dict(inbox, live_switch_enabled=False)}):
        assert qmt.execution_rejection(**{**check, **change})
    check.update(order=dict(order, side="BUY"), inbox=dict(inbox, today_buy_yuan=1000))
    assert not qmt.execution_rejection(**check)
    for change in ({"cash": 999}, {"total_asset": 48000}, {"inbox": dict(inbox, today_buy_yuan=60000)}):
        assert qmt.execution_rejection(**{**check, **change})


def test_relay_keeps_one_unread_bound_handoff_without_republishing(account, tmp_path, monkeypatch):
    engine, snapshot, _ = account
    confirm(engine, snapshot)
    state, orders = tmp_path / "state", tmp_path / "orders"
    state.write_text(json.dumps(dict(snapshot, ts=snapshot["source_at"])), encoding="utf-8")
    monkeypatch.setattr(relay, "STATE_OUT_PATH", str(state))
    monkeypatch.setattr(relay, "ORDERS_IN_PATH", str(orders))
    monkeypatch.setattr(relay, "time", type("Clock", (), {"time": lambda: snapshot["source_at"]}))
    monkeypatch.setattr(relay, "_bridge_signing_secret", lambda: "fixture")

    def post(url, payload):
        assert url.endswith("/bridge/sync")
        reply = broker.sync_from_bigqmt_bridge(engine, **payload)
        reply["bridge_signature"] = broker.sign_bridge_payload(reply, "fixture")
        return reply

    monkeypatch.setattr(relay, "_post_json", post)
    assert relay.sync_once()
    inbox = json.loads(orders.read_bytes())
    assert len(inbox["bound_orders"]) == 1
    assert "queued_orders" not in inbox
    monkeypatch.setattr(relay, "_atomic_write_json", lambda *_: pytest.fail("unexpected repeat handoff"))
    assert relay.sync_once()


@pytest.mark.parametrize("outcome", ["UNKNOWN", "BLOCKED"])
def test_local_dispatch_is_durable_and_never_retries(account, monkeypatch, outcome):
    engine, snapshot, _ = account
    uid = confirm(engine, snapshot)["order_uid"]
    inbox = broker.sync_from_bigqmt_bridge(engine, **snapshot)
    now = snapshot["source_at"]
    inbox.update(ts=now, source_at=now, bound_orders=inbox.pop("queued_orders"))
    persisted, attempts, states = [], [], []

    def save(uids):
        if outcome == "BLOCKED":
            raise OSError("fixture")
        persisted.extend(uids)

    def disconnected(*args):
        attempts.append(args[-2])
        raise TimeoutError

    for key, value in dict(
        ACCOUNT_ID="fixture", BRIDGE_INSTANCE=snapshot["bridge_instance"],
        _HANDLED_UID_LIST=[], _HANDLED_UIDS=set(), _ORDER_ACKS={},
        _read_account_and_positions=lambda: (50000, 20000, 30000, 0, []),
        _read_json=lambda _: inbox, _save_handled_uids=save, _is_local_armed=lambda: True,
        _atomic_write_json=lambda _, obj: states.append(obj),
        time=SimpleNamespace(time=lambda: now, gmtime=qmt.time.gmtime),
    ).items():
        monkeypatch.setattr(qmt, key, value)
    monkeypatch.setattr(qmt, "passorder", disconnected, raising=False)
    qmt.sync_live_broker(None)
    qmt.sync_live_broker(None)
    assert attempts == persisted == ([uid] if outcome == "UNKNOWN" else [])
    assert states[-1]["order_acks"][0]["status"] == outcome
    assert states[-1]["protocol"] == "gj-live-bound-v2"
    assert states[-1]["model_version"] == qmt.MODEL_VERSION
    assert states[-1]["order_acks"][0]["bridge_instance"] == snapshot["bridge_instance"]


def test_broker_returned_account_must_match():
    asset = SimpleNamespace(account_id="fixture")
    qmt.check_broker_account("fixture", asset, [])
    for bad in (None, [SimpleNamespace(m_strAccountID="other")]):
        with pytest.raises(ValueError):
            qmt.check_broker_account("fixture", asset, bad)
    with pytest.raises(ValueError):
        qmt.check_broker_account("other", asset, [])


def test_mini_query_failure_is_definitive_non_execution():
    trader = SimpleNamespace(query_stock_asset=lambda _: None, query_stock_positions=lambda _: [])
    assert "未下单" in mini._recheck_order(trader, None, "fixture", {}, {}, 0, "instance", False)


def test_peak_is_per_shanghai_day(account):
    engine, snapshot, clock = account
    snapshot["total_asset"] = 48000
    assert broker.sync_from_bigqmt_bridge(engine, **snapshot)["drawdown_pct"] == 4
    clock[0] += timedelta(days=1)
    snapshot["source_at"] += 86400
    result = broker.sync_from_bigqmt_bridge(engine, **snapshot)
    assert result["peak_asset"] == 48000 and result["drawdown_pct"] == 0


def test_submitted_order_is_reserved_only_for_its_account(account):
    engine, snapshot, _ = account
    uid = confirm(engine, snapshot, quantity=1500)["order_uid"]
    broker.sync_from_bigqmt_bridge(engine, **snapshot)
    identity = {key: snapshot[key] for key in ("account_ref", "bridge_instance")}
    assert broker.ack_bridge_order(engine, order_uid=uid, status="SUBMITTED", **identity)["updated"]
    snapshot.update(frozen_cash=15000)
    assert broker.sync_from_bigqmt_bridge(engine, **snapshot)["today_buy_yuan"] == 15000
    assert not confirm(engine, snapshot, confirmation_id="d"*32, stock_code="000002", quantity=600)["accepted"]
    other = dict(snapshot, account_ref="b"*64, bridge_instance="c"*32)
    assert broker.sync_from_bigqmt_bridge(engine, **other)["today_buy_yuan"] == 0
    assert broker.get_live_broker_status(engine)["risk_limits"]["today_buy_yuan"] == 0
    assert confirm(engine, other, confirmation_id="e"*32, quantity=1500)["accepted"]


@pytest.mark.parametrize("once", [False, True])
def test_mini_empty_query_skips_poll_without_claim(monkeypatch, once):
    assets = iter([None, SimpleNamespace(account_id="fixture", total_asset=5000)])
    synced, waits = [], []

    def wait(seconds):
        waits.append(seconds)
        if len(waits) == 2:
            raise KeyboardInterrupt

    trader = SimpleNamespace(start=lambda: None, stop=lambda: None, connect=lambda: 0, subscribe=lambda _: 0,
                             query_stock_asset=lambda _: next(assets), query_stock_positions=lambda _: [])
    monkeypatch.setitem(sys.modules, "xtquant", SimpleNamespace(xtconstant=None))
    monkeypatch.setitem(sys.modules, "xtquant.xttrader", SimpleNamespace(XtQuantTrader=lambda *_: trader))
    monkeypatch.setitem(sys.modules, "xtquant.xttype", SimpleNamespace(StockAccount=lambda *_: None))
    monkeypatch.setattr(sys, "argv", ["fixture"] + (["--once"] if once else []))
    monkeypatch.setattr(mini, "_load_env", lambda: {"DATABASE_URL": "fixture", "GJ_QMT_ACCOUNT_ID": "fixture"})
    monkeypatch.setattr(mini, "create_engine", lambda *args, **kwargs: None)
    monkeypatch.setattr(mini, "time", SimpleNamespace(time=lambda: 1, sleep=wait))
    monkeypatch.setattr(mini, "sync_from_bigqmt_bridge",
                        lambda _, **state: synced.append(state["total_asset"]) or {"queued_orders": []})
    assert mini.main() == (3 if once else 0)
    assert synced == ([] if once else [5000])
    assert waits == ([] if once else [10, 10])


@pytest.mark.parametrize("mode,stamp", [("READONLY_SYNC", 1999), ("LIVE_ARMED", 1900), ("LIVE_ARMED", None)])
def test_readonly_reload_cannot_rearm_from_old_marker(tmp_path, monkeypatch, mode, stamp):
    import os
    flag = tmp_path / "ARM_LIVE.flag"
    flag.write_text("ARM_LIVE=1", encoding="utf8")
    os.utime(flag, (1000, 1000))
    for key, value in dict(
        ARM_FLAG_PATH=str(flag), _READONLY_THROUGH=0, _load_account_id=lambda: "fixture",
        _load_handled_uids=lambda: [], _read_json=lambda _: {"bridge_mode": mode, "ts": stamp, "account_ref": qmt.account_reference("fixture")},
        sync_live_broker=lambda _: None, _ORDER_ACKS={}, _HANDLED_UIDS=set(), _HANDLED_UID_LIST=[],
        ACCOUNT_ID="", SOURCE_SHA256="", BRIDGE_INSTANCE="", IPC_DIR=str(tmp_path),
        time=SimpleNamespace(time=lambda: 2000),
    ).items():
        monkeypatch.setattr(qmt, key, value)
    qmt.init(SimpleNamespace(set_account=lambda _: None, run_time=lambda *a: None))
    assert not qmt._is_local_armed()
    os.utime(flag, (2001, 2001))
    assert qmt._is_local_armed()


def test_qmt_selected_stock_account_and_embedded_source_receipt(tmp_path, monkeypatch):
    import hashlib
    from pathlib import Path
    from tools.render_live_broker import render_live_broker

    src = Path(qmt.__file__).read_bytes().replace(b"\r\n", b"\n")
    model = render_live_broker(src)
    runtime = {"account": "00001234", "accountType": "STOCK"}
    exec(compile(model, "PROBIGA_LIVE_BROKER.py", "exec"), runtime)
    def restricted_open(path, *args, **kwargs):
        if Path(path).exists():
            raise PermissionError("existing file not available")
        return open(path, *args, **kwargs)
    assigned, states = [], []
    runtime.update(open=restricted_open, IPC_DIR=str(tmp_path),
                   STATE_OUT_PATH=str(tmp_path/"state_out.json"),
                   HANDLED_UIDS_PATH=str(tmp_path/"handled_uids.json"),
                   ARM_FLAG_PATH=str(tmp_path/"ARM_LIVE.flag"),
                   ORDERS_IN_PATH=str(tmp_path/"orders_in.json"),
                   _read_account_and_positions=lambda: (1, 1, 0, 0, []),
                   _atomic_write_json=lambda _, state: states.append(state))
    for name in ["state_out.json", "handled_uids.json", "ARM_LIVE.flag", "orders_in.json"]:
        (tmp_path/name).write_text("{}", encoding="utf-8")
    ctx = SimpleNamespace(set_account=assigned.append, run_time=lambda *a: None)
    monkeypatch.setenv("PROBIGA_GJ_ACCOUNT_ID", "9999")
    runtime["init"](ctx)
    assert assigned == ["00001234"]
    assert states[-1]["bridge_mode"] == "READONLY_SYNC" and not states[-1]["order_acks"]
    assert states[-1]["source_sha256"] == hashlib.sha256(src).hexdigest()
    runtime["accountType"] = "FUTURE"
    assert runtime["_load_account_id"]() == ""
    runtime.update(account="", accountType="STOCK")
    assert runtime["_load_account_id"]() == ""
